package distributed

import (
	"encoding/gob"
	"errors"
	"fmt"
	"io"
	"net"
	"sync"
	"sync/atomic"
	"time"
)

// ──────────────────────────────────────────────
// TCP Transport — Unsupported Until Peer Authentication Exists
// ──────────────────────────────────────────────

// TCPTransport retains the legacy API, but network federation is unsupported.
// Its plaintext protocol has no verified peer identity or entry authorization.
// Use InProcessSyncTransport only for trusted, same-process coordination.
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

var errTCPFederationUnsupported = fmt.Errorf("distributed: authenticated TCP federation is not implemented: %w", errors.ErrUnsupported)

// NewTCPTransport rejects network federation before binding or starting workers.
// TLS configuration fields do not make the legacy plaintext protocol secure.
func NewTCPTransport(cfg Config, listenAddr string) (*TCPTransport, error) {
	return nil, errTCPFederationUnsupported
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
	return nil, errTCPFederationUnsupported
}

func (tt *TCPTransport) RequestFullSync(peerID NodeID, scope SyncScope) (*SyncBatch, error) {
	return tt.doRequest(peerID, 1, scope, nil)
}

func (tt *TCPTransport) RequestDeltaSync(peerID NodeID, scope SyncScope, versions *VersionVector) (*SyncBatch, error) {
	return tt.doRequest(peerID, 2, scope, versions)
}

func (tt *TCPTransport) SendSyncBatch(peerID NodeID, batch *SyncBatch) error {
	return errTCPFederationUnsupported
}

// ──────────────────────────────────────────────
// Connection pool
// ──────────────────────────────────────────────

func (tt *TCPTransport) getConn(peerID NodeID, addr string) (*tcpConn, error) {
	return nil, errTCPFederationUnsupported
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
