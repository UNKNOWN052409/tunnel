package distributed

import (
	"encoding/gob"
	"fmt"
	"io"
	"net"
	"sync"
	"sync/atomic"
	"time"
)

// ──────────────────────────────────────────────
// TCP Transport — Real Network SyncTransport
// ──────────────────────────────────────────────

// TCPTransport implements SyncTransport over TCP using gob encoding.
// Each connection is short-lived with configurable timeout.
// A connection pool keeps recently-used connections warm for reuse.
type TCPTransport struct {
	cfg       Config
	listener  net.Listener
	handlers  map[NodeID]SyncEngineHandler
	mu        sync.RWMutex
	localAddr string
	stopCh    chan struct{}
	wg        sync.WaitGroup

	// Address resolution
	resolveFn func(NodeID) (string, bool)
	resolveMu sync.RWMutex

	// Connection pool
	poolMu  sync.Mutex
	pool    map[string]*tcpConn // key = "peerID:addr"
	poolTTL time.Duration

	// Metrics
	connects    atomic.Uint64
	disconnects atomic.Uint64
	sends       atomic.Uint64
	recvs       atomic.Uint64
	errCount    atomic.Uint64
}

// SyncEngineHandler combines the sync engine methods needed by TCPTransport.
type SyncEngineHandler interface {
	GenerateFullSync(scope SyncScope) (*SyncBatch, error)
	GenerateDeltaSync(scope SyncScope, versions *VersionVector) (*SyncBatch, error)
	ReceiveSyncBatch(batch *SyncBatch) error
}

type tcpConn struct {
	conn net.Conn
	enc  *gob.Encoder
	dec  *gob.Decoder
	used time.Time
	addr string
	id   string
}

// NewTCPTransport creates a TCP transport. If listenAddr is empty, client-only mode.
func NewTCPTransport(cfg Config, listenAddr string) (*TCPTransport, error) {
	tt := &TCPTransport{
		cfg:      cfg,
		handlers: make(map[NodeID]SyncEngineHandler),
		pool:     make(map[string]*tcpConn),
		poolTTL:  30 * time.Second,
		stopCh:   make(chan struct{}),
	}

	if listenAddr != "" {
		ln, err := net.Listen("tcp", listenAddr)
		if err != nil {
			return nil, fmt.Errorf("tcp listen %s: %w", listenAddr, err)
		}
		tt.listener = ln
		tt.localAddr = ln.Addr().String()
		tt.wg.Add(1)
		go tt.acceptLoop()
	}

	return tt, nil
}

// LocalAddr returns the listening address.
func (tt *TCPTransport) LocalAddr() string { return tt.localAddr }

// Register registers a handler for incoming requests.
func (tt *TCPTransport) Register(nodeID NodeID, handler SyncEngineHandler) {
	tt.mu.Lock()
	defer tt.mu.Unlock()
	tt.handlers[nodeID] = handler
}

// Unregister removes a handler.
func (tt *TCPTransport) Unregister(nodeID NodeID) {
	tt.mu.Lock()
	defer tt.mu.Unlock()
	delete(tt.handlers, nodeID)
}

// SetAddrResolver sets the function used to resolve peer NodeID -> "host:port".
func (tt *TCPTransport) SetAddrResolver(fn func(NodeID) (string, bool)) {
	tt.resolveMu.Lock()
	defer tt.resolveMu.Unlock()
	tt.resolveFn = fn
}

// Stop shuts down the transport.
func (tt *TCPTransport) Stop() {
	close(tt.stopCh)
	if tt.listener != nil {
		tt.listener.Close()
	}
	tt.poolMu.Lock()
	for key, pc := range tt.pool {
		pc.conn.Close()
		delete(tt.pool, key)
	}
	tt.poolMu.Unlock()
	tt.wg.Wait()
}

// ──────────────────────────────────────────────
// Accept loop
// ──────────────────────────────────────────────

func (tt *TCPTransport) acceptLoop() {
	defer tt.wg.Done()
	defer tt.listener.Close()

	var delay time.Duration
	for {
		conn, err := tt.listener.Accept()
		if err != nil {
			select {
			case <-tt.stopCh:
				return
			default:
			}
			if delay == 0 {
				delay = 5 * time.Millisecond
			} else {
				delay *= 2
			}
			if delay > time.Second {
				delay = time.Second
			}
			time.Sleep(delay)
			continue
		}
		delay = 0
		tt.connects.Add(1)
		tt.wg.Add(1)
		go tt.handleConn(conn)
	}
}

// wireFrame is the top-level wire format.
type wireFrame struct {
	Type    byte   // 1=fullSyncReq, 2=deltaSyncReq, 3=syncBatch, 4=ack, 5=err
	Scope   uint64 // SyncScope for request types
	NodeID  string
	Payload []byte // gob-encoded SyncBatch for syncBatch type
	Err     string
}

func init() {
	gob.Register(&SyncBatch{})
	gob.Register(SyncEntry{})
	gob.Register(Capability{})
	gob.Register(NodeMetadata{})
	gob.Register(map[string]interface{}{})
	gob.Register(map[NodeID]uint64{})
}

func (tt *TCPTransport) handleConn(conn net.Conn) {
	defer tt.wg.Done()
	defer conn.Close()
	defer tt.disconnects.Add(1)

	conn.SetDeadline(time.Now().Add(tt.cfg.SyncTimeout))
	dec := gob.NewDecoder(conn)
	enc := gob.NewEncoder(conn)

	var frame wireFrame
	if err := dec.Decode(&frame); err != nil {
		tt.errCount.Add(1)
		return
	}

	tt.mu.RLock()
	handler, ok := tt.handlers[NodeID(frame.NodeID)]
	tt.mu.RUnlock()

	if !ok {
		enc.Encode(wireFrame{Type: 5, Err: "unknown handler"})
		return
	}

	switch frame.Type {
	case 1: // fullSyncReq
		scope := SyncScope(frame.Scope)
		batch, err := handler.GenerateFullSync(scope)
		if err != nil {
			enc.Encode(wireFrame{Type: 5, Err: err.Error()})
			return
		}
		var buf bytesBuffer2
		if err := gob.NewEncoder(&buf).Encode(batch); err != nil {
			enc.Encode(wireFrame{Type: 5, Err: err.Error()})
			return
		}
		enc.Encode(wireFrame{Type: 3, Payload: buf.Bytes()})

	case 2: // deltaSyncReq
		scope := SyncScope(frame.Scope)
		vv := NewVersionVector()
		if len(frame.Payload) > 0 {
			var snap map[NodeID]uint64
			if err := gob.NewDecoder(&bytesBuffer2{B: frame.Payload}).Decode(&snap); err == nil {
				for k, v := range snap {
					vv.Set(k, v)
				}
			}
		}
		batch, err := handler.GenerateDeltaSync(scope, vv)
		if err != nil {
			enc.Encode(wireFrame{Type: 5, Err: err.Error()})
			return
		}
		var buf bytesBuffer2
		if err := gob.NewEncoder(&buf).Encode(batch); err != nil {
			enc.Encode(wireFrame{Type: 5, Err: err.Error()})
			return
		}
		enc.Encode(wireFrame{Type: 3, Payload: buf.Bytes()})

	case 3: // syncBatch
		var batch SyncBatch
		if err := gob.NewDecoder(&bytesBuffer2{B: frame.Payload}).Decode(&batch); err != nil {
			tt.errCount.Add(1)
			enc.Encode(wireFrame{Type: 5, Err: err.Error()})
			return
		}
		if err := handler.ReceiveSyncBatch(&batch); err != nil {
			tt.errCount.Add(1)
			enc.Encode(wireFrame{Type: 5, Err: err.Error()})
			return
		}
		tt.recvs.Add(1)
		enc.Encode(wireFrame{Type: 4}) // ack

	default:
		tt.errCount.Add(1)
		enc.Encode(wireFrame{Type: 5, Err: "unknown message type"})
	}
}

// ──────────────────────────────────────────────
// SyncTransport implementation
// ──────────────────────────────────────────────

func (tt *TCPTransport) doRequest(peerID NodeID, reqType byte, scope SyncScope, vv *VersionVector) (*SyncBatch, error) {
	addr, ok := tt.resolveAddr(peerID)
	if !ok || addr == "" {
		return nil, NewError(ErrNodeNotFound, "no address for peer "+string(peerID))
	}

	pc, err := tt.getConn(peerID, addr)
	if err != nil {
		return nil, err
	}
	defer tt.putConn(pc)

	pc.conn.SetDeadline(time.Now().Add(tt.cfg.SyncTimeout))

	// Build frame
	frame := wireFrame{
		Type:   reqType,
		Scope:  uint64(scope),
		NodeID: string(peerID),
	}
	if reqType == 2 && vv != nil {
		var buf bytesBuffer2
		gob.NewEncoder(&buf).Encode(vv.Snapshot())
		frame.Payload = buf.Bytes()
	}

	if err := pc.enc.Encode(frame); err != nil {
		tt.errCount.Add(1)
		tt.killConn(peerID)
		return nil, fmt.Errorf("send request: %w", err)
	}

	var resp wireFrame
	if err := pc.dec.Decode(&resp); err != nil {
		tt.errCount.Add(1)
		tt.killConn(peerID)
		return nil, fmt.Errorf("receive response: %w", err)
	}

	if resp.Type == 5 {
		return nil, fmt.Errorf("remote error: %s", resp.Err)
	}
	if resp.Type != 3 || len(resp.Payload) == 0 {
		return nil, fmt.Errorf("unexpected response type %d", resp.Type)
	}

	var batch SyncBatch
	if err := gob.NewDecoder(&bytesBuffer2{B: resp.Payload}).Decode(&batch); err != nil {
		return nil, fmt.Errorf("decode batch: %w", err)
	}

	tt.sends.Add(1)
	return &batch, nil
}

func (tt *TCPTransport) RequestFullSync(peerID NodeID, scope SyncScope) (*SyncBatch, error) {
	return tt.doRequest(peerID, 1, scope, nil)
}

func (tt *TCPTransport) RequestDeltaSync(peerID NodeID, scope SyncScope, versions *VersionVector) (*SyncBatch, error) {
	return tt.doRequest(peerID, 2, scope, versions)
}

func (tt *TCPTransport) SendSyncBatch(peerID NodeID, batch *SyncBatch) error {
	addr, ok := tt.resolveAddr(peerID)
	if !ok || addr == "" {
		return NewError(ErrNodeNotFound, "no address for peer "+string(peerID))
	}

	pc, err := tt.getConn(peerID, addr)
	if err != nil {
		return err
	}
	defer tt.putConn(pc)

	pc.conn.SetDeadline(time.Now().Add(tt.cfg.SyncTimeout))

	var buf bytesBuffer2
	if err := gob.NewEncoder(&buf).Encode(batch); err != nil {
		return fmt.Errorf("encode batch: %w", err)
	}

	frame := wireFrame{Type: 3, Payload: buf.Bytes(), NodeID: string(peerID)}
	if err := pc.enc.Encode(frame); err != nil {
		tt.errCount.Add(1)
		tt.killConn(peerID)
		return fmt.Errorf("send batch: %w", err)
	}

	var resp wireFrame
	if err := pc.dec.Decode(&resp); err != nil {
		tt.errCount.Add(1)
		tt.killConn(peerID)
		return fmt.Errorf("receive ack: %w", err)
	}

	if resp.Type == 5 {
		return fmt.Errorf("remote error: %s", resp.Err)
	}

	tt.sends.Add(1)
	return nil
}

// ──────────────────────────────────────────────
// Connection pool
// ──────────────────────────────────────────────

func (tt *TCPTransport) getConn(peerID NodeID, addr string) (*tcpConn, error) {
	key := string(peerID) + "@" + addr

	tt.poolMu.Lock()
	if pc, ok := tt.pool[key]; ok && time.Since(pc.used) < tt.poolTTL {
		pc.used = time.Now()
		tt.poolMu.Unlock()
		return pc, nil
	}
	tt.poolMu.Unlock()

	// Create new connection
	conn, err := net.DialTimeout("tcp", addr, 5*time.Second)
	if err != nil {
		tt.errCount.Add(1)
		return nil, fmt.Errorf("dial %s: %w", addr, err)
	}
	tt.connects.Add(1)

	pc := &tcpConn{
		conn: conn,
		enc:  gob.NewEncoder(conn),
		dec:  gob.NewDecoder(conn),
		used: time.Now(),
		addr: addr,
		id:   key,
	}

	tt.poolMu.Lock()
	if old, ok := tt.pool[key]; ok {
		old.conn.Close()
	}
	tt.pool[key] = pc
	tt.poolMu.Unlock()

	return pc, nil
}

func (tt *TCPTransport) putConn(pc *tcpConn) {
	tt.poolMu.Lock()
	if e, ok := tt.pool[pc.id]; ok && e == pc {
		e.used = time.Now()
	}
	tt.poolMu.Unlock()
}

func (tt *TCPTransport) killConn(peerID NodeID) {
	tt.poolMu.Lock()
	for key, pc := range tt.pool {
		if pc.id == string(peerID) || len(key) > len(peerID) && key[:len(peerID)] == string(peerID) {
			pc.conn.Close()
			delete(tt.pool, key)
		}
	}
	tt.poolMu.Unlock()
	tt.disconnects.Add(1)
}

func (tt *TCPTransport) resolveAddr(peerID NodeID) (string, bool) {
	tt.resolveMu.RLock()
	fn := tt.resolveFn
	tt.resolveMu.RUnlock()
	if fn != nil {
		return fn(peerID)
	}
	return "", false
}

// ──────────────────────────────────────────────
// Metrics
// ──────────────────────────────────────────────

// Stats returns transport metrics.
func (tt *TCPTransport) Stats() map[string]uint64 {
	return map[string]uint64{
		"connects":    tt.connects.Load(),
		"disconnects": tt.disconnects.Load(),
		"sends":       tt.sends.Load(),
		"recvs":       tt.recvs.Load(),
		"errors":      tt.errCount.Load(),
	}
}

// ──────────────────────────────────────────────
// bytesBuffer2 implements io.ReadWriter for gob
// ──────────────────────────────────────────────

type bytesBuffer2 struct {
	B []byte
	r int
}

func (b *bytesBuffer2) Write(p []byte) (int, error) {
	b.B = append(b.B, p...)
	return len(p), nil
}

func (b *bytesBuffer2) Read(p []byte) (int, error) {
	if b.r >= len(b.B) {
		return 0, io.EOF
	}
	n := copy(p, b.B[b.r:])
	b.r += n
	return n, nil
}

func (b *bytesBuffer2) Bytes() []byte {
	return b.B
}
