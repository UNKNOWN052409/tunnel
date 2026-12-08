package tunnel

import (
	"context"
	"encoding/binary"
	"fmt"
	"io"
	"net"
	"os"
	"sync"
	"sync/atomic"
	"time"
)

const (
	frameHeaderSize                        = 14
	controlChannelID             ChannelID = 0
	minDataChannelID             ChannelID = 1
	maxFramePayloadSize                    = 16 * 1024 * 1024
	defaultReceiveWindow                   = 256 * 1024
	defaultSendWindow                      = 64 * 1024
	defaultControlEnqueueTimeout           = time.Second
	// defaultChannelBufferMax is the maximum bytes buffered per channel.
	// When exceeded, backpressure withholds send credits from the peer.
	// This prevents unbounded per-channel memory growth (FCTR-019).
	defaultChannelBufferMax = 4 * 1024 * 1024 // 4 MB
)

const (
	flagSYN  byte = 0x01
	flagFIN  byte = 0x02
	flagRST  byte = 0x04
	flagCRD  byte = 0x08
	flagDATA byte = 0x10
	flagACK  byte = 0x20
)

const (
	ctrlPing                  byte = 0x01
	ctrlPong                  byte = 0x02
	ctrlCreditUpdate          byte = 0x03
	ctrlCapabilityNegotiation byte = 0x04
	ctrlSessionCreate         byte = 0x05
	ctrlSessionClose          byte = 0x06
	ctrlError                 byte = 0x07
)

// Conn is a subset of transport.Conn used internally by the multiplexer.
type Conn interface {
	Read(p []byte) (int, error)
	Write(p []byte) (int, error)
	Close() error
	LocalAddr() net.Addr
	RemoteAddr() net.Addr
	SetReadDeadline(t time.Time) error
	SetWriteDeadline(t time.Time) error
	Flush() error
}

const wireChunkSize = 16 * 1024

type channel struct {
	mu                          sync.Mutex
	id                          ChannelID
	generation                  uint64
	state                       ChannelState
	mux                         *multiplexer
	readBuf                     *bytesBuffer
	readMu                      sync.Mutex
	writeMu                     sync.Mutex
	readDeadline, writeDeadline time.Time
	readWaiting                 chan struct{}
	deadlineChanged             chan struct{}
	sendWindow, recvWindow      int32
	maxSendWindow               int32
	closeOnce                   sync.Once
	writeOnce                   sync.Once
	closeCh                     chan struct{}
	writeClosed                 chan struct{}
	remoteClose                 int32
}

type bytesBuffer struct {
	mu                 sync.Mutex
	buf                []byte
	closed             bool
	err                error
	maxSize, highWater int
	changed            chan struct{}
}

func newBytesBuffer() *bytesBuffer { return &bytesBuffer{changed: make(chan struct{})} }
func (b *bytesBuffer) wakeLocked() { close(b.changed); b.changed = make(chan struct{}) }
func (b *bytesBuffer) wake()       { b.mu.Lock(); b.wakeLocked(); b.mu.Unlock() }
func (b *bytesBuffer) WithMaxSize(max int) *bytesBuffer {
	b.mu.Lock()
	b.maxSize = max
	b.highWater = max * 3 / 4
	b.wakeLocked()
	b.mu.Unlock()
	return b
}
func (b *bytesBuffer) Len() int { b.mu.Lock(); defer b.mu.Unlock(); return len(b.buf) }
func (b *bytesBuffer) AboveHighWater() bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.maxSize > 0 && len(b.buf) >= b.highWater
}
func waitChange(ch <-chan struct{}, stop <-chan struct{}, deadline time.Time) error {
	if deadline.IsZero() {
		select {
		case <-ch:
			return nil
		case <-stop:
			return ErrChannelClosed
		}
	}
	remaining := time.Until(deadline)
	if remaining <= 0 {
		return os.ErrDeadlineExceeded
	}
	timer := time.NewTimer(remaining)
	defer timer.Stop()
	select {
	case <-ch:
		return nil
	case <-stop:
		return ErrChannelClosed
	case <-timer.C:
		return os.ErrDeadlineExceeded
	}
}
func (b *bytesBuffer) Write(data []byte) (int, error) {
	n := 0
	for n < len(data) {
		b.mu.Lock()
		if b.closed {
			e := b.err
			b.mu.Unlock()
			if e == nil {
				e = io.ErrClosedPipe
			}
			return n, e
		}
		room := len(data) - n
		if b.maxSize > 0 {
			room = min(room, b.maxSize-len(b.buf))
		}
		if room == 0 {
			changed := b.changed
			b.mu.Unlock()
			_ = waitChange(changed, nil, time.Time{})
			continue
		}
		b.buf = append(b.buf, data[n:n+room]...)
		n += room
		b.wakeLocked()
		b.mu.Unlock()
	}
	return n, nil
}
func (b *bytesBuffer) tryWrite(data []byte) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.closed {
		return io.ErrClosedPipe
	}
	if b.maxSize > 0 && len(b.buf)+len(data) > b.maxSize {
		return ErrFlowControlBlocked
	}
	b.buf = append(b.buf, data...)
	b.wakeLocked()
	return nil
}
func (b *bytesBuffer) Read(p []byte) (int, error) {
	return b.read(p, func() time.Time { return time.Time{} }, nil)
}
func (b *bytesBuffer) read(p []byte, deadline func() time.Time, stop <-chan struct{}) (int, error) {
	if len(p) == 0 {
		return 0, nil
	}
	for {
		b.mu.Lock()
		if len(b.buf) > 0 {
			n := copy(p, b.buf)
			b.buf = b.buf[n:]
			if len(b.buf) == 0 {
				b.buf = nil
			}
			b.wakeLocked()
			b.mu.Unlock()
			return n, nil
		}
		if b.closed {
			err := b.err
			b.mu.Unlock()
			if err == nil {
				err = io.EOF
			}
			return 0, err
		}
		changed := b.changed
		b.mu.Unlock()
		if err := waitChange(changed, stop, deadline()); err != nil {
			return 0, err
		}
	}
}
func (b *bytesBuffer) finish(err error) {
	b.mu.Lock()
	if !b.closed {
		b.closed = true
		b.err = err
		b.wakeLocked()
	}
	b.mu.Unlock()
}
func (b *bytesBuffer) Close() error { b.finish(nil); return nil }

type frame struct {
	id         ChannelID
	generation uint64
	flags      byte
	payload    []byte
	done       chan error
}
type multiplexer struct {
	conn                                 Conn
	closeCh                              chan struct{}
	closed                               int32
	mu                                   sync.RWMutex
	channels                             map[ChannelID]*channel
	nextID                               uint8
	generations, peerGenerations         [256]uint64
	initiator                            bool
	roleConfigured                       bool
	maxChannels                          int
	acceptChan                           chan *channel
	defaultSendWindow, defaultRecvWindow int32
	writeCh, controlCh                   chan frame
	readDone, writeDone                  chan struct{}
	startOnce                            sync.Once
	bytesIn, bytesOut                    atomic.Uint64
	lastReceived                         atomic.Int64
	keepalive                            bool
	heartbeatInterval, heartbeatTimeout  time.Duration
	err                                  error
	onActivity                           func(sent, received uint64)
	sessionDeadline                      time.Time
}

func newMultiplexer(conn Conn, opts ...MultiplexerOption) *multiplexer {
	m := &multiplexer{conn: conn, closeCh: make(chan struct{}), channels: make(map[ChannelID]*channel), initiator: true, nextID: 1, maxChannels: 64, keepalive: true, heartbeatInterval: 15 * time.Second, heartbeatTimeout: 60 * time.Second, acceptChan: make(chan *channel, 64), defaultSendWindow: defaultSendWindow, defaultRecvWindow: defaultReceiveWindow, writeCh: make(chan frame, 256), controlCh: make(chan frame, 256), readDone: make(chan struct{}), writeDone: make(chan struct{})}
	for _, o := range opts {
		o(m)
	}
	if !m.initiator {
		m.nextID = 2
	}
	m.lastReceived.Store(time.Now().UnixNano())
	return m
}

type MultiplexerOption func(*multiplexer)

func WithDefaultSendWindow(size int) MultiplexerOption {
	return func(m *multiplexer) {
		if size > 0 && size <= defaultChannelBufferMax {
			m.defaultSendWindow = int32(size)
		}
	}
}
func WithDefaultRecvWindow(size int) MultiplexerOption {
	return func(m *multiplexer) {
		if size > 0 && size <= defaultChannelBufferMax {
			m.defaultRecvWindow = int32(size)
		}
	}
}
func WithMultiplexerInitiator(initiator bool) MultiplexerOption {
	return func(m *multiplexer) { m.initiator = initiator; m.roleConfigured = true }
}
func (m *multiplexer) Start() {
	m.startOnce.Do(func() {
		go m.readLoop()
		go m.writeLoop()
		if m.keepalive {
			go m.heartbeatLoop()
		}
	})
}
func (m *multiplexer) makeChannel(id ChannelID) *channel {
	return &channel{id: id, state: ChannelStateOpen, mux: m, readBuf: newBytesBuffer().WithMaxSize(int(m.defaultRecvWindow)), recvWindow: m.defaultRecvWindow, closeCh: make(chan struct{}), writeClosed: make(chan struct{}), readWaiting: make(chan struct{}, 1), deadlineChanged: make(chan struct{})}
}
func (m *multiplexer) OpenChannel(ctx context.Context) (*channel, error) {
	return m.openChannel(ctx, int(m.defaultRecvWindow))
}
func (m *multiplexer) openChannel(ctx context.Context, receiveWindow int) (*channel, error) {
	if receiveWindow <= 0 || receiveWindow > defaultChannelBufferMax {
		return nil, fmt.Errorf("tunnel: receive window must be between 1 and %d", defaultChannelBufferMax)
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	m.mu.Lock()
	if atomic.LoadInt32(&m.closed) != 0 {
		m.mu.Unlock()
		return nil, ErrTunnelClosed
	}
	id := m.findAvailableID()
	if id == 0 || len(m.channels) >= m.maxChannels {
		m.mu.Unlock()
		return nil, ErrChannelBusy
	}
	ch := m.makeChannel(ChannelID(id))
	ch.readBuf = newBytesBuffer().WithMaxSize(receiveWindow)
	ch.recvWindow = int32(receiveWindow)
	ch.readDeadline, ch.writeDeadline = m.sessionDeadline, m.sessionDeadline
	ch.generation = m.generations[id] + 1
	if ch.generation == 0 {
		m.mu.Unlock()
		return nil, ErrChannelBusy
	}
	m.generations[id] = ch.generation
	m.channels[ch.id] = ch
	m.nextID = id + 2
	m.mu.Unlock()
	payload := make([]byte, 4)
	binary.BigEndian.PutUint32(payload, uint32(receiveWindow))
	if err := m.enqueue(ctx, frame{id: ch.id, generation: ch.generation, flags: flagSYN, payload: payload}, nil, noDeadline); err != nil {
		m.dropChannel(ch, err)
		return nil, err
	}
	return ch, nil
}
func (m *multiplexer) AcceptChannel(ctx context.Context) (*channel, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	select {
	case <-m.closeCh:
		return nil, ErrTunnelClosed
	default:
	}
	select {
	case ch := <-m.acceptChan:
		return ch, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-m.closeCh:
		return nil, ErrTunnelClosed
	}
}
func (m *multiplexer) shutdown(err error) {
	if !atomic.CompareAndSwapInt32(&m.closed, 0, 1) {
		return
	}
	m.mu.Lock()
	m.err = err
	close(m.closeCh)
	for id, ch := range m.channels {
		ch.finish(err)
		delete(m.channels, id)
	}
	m.mu.Unlock()
	_ = m.conn.Close()
}
func (m *multiplexer) Close() error { m.shutdown(ErrTunnelClosed); return nil }
func (m *multiplexer) findAvailableID() uint8 {
	id := m.nextID
	if id == 0 || (id&1 == 1) != m.initiator {
		if m.initiator {
			id = 1
		} else {
			id = 2
		}
	}
	for tries := 0; tries < 128; tries++ {
		if id != 0 {
			if _, ok := m.channels[ChannelID(id)]; !ok {
				return id
			}
		}
		id += 2
		if id == 0 {
			if m.initiator {
				id = 1
			} else {
				id = 2
			}
		}
	}
	return 0
}
func (m *multiplexer) enqueueFrame(id ChannelID, flags byte, payload []byte) error {
	m.mu.RLock()
	var generation uint64
	if ch := m.channels[id]; ch != nil {
		generation = ch.generation
	}
	m.mu.RUnlock()
	return m.enqueue(context.Background(), frame{id: id, generation: generation, flags: flags, payload: payload}, nil, noDeadline)
}
func noDeadline() (time.Time, <-chan struct{}) { return time.Time{}, nil }
func (m *multiplexer) enqueue(ctx context.Context, f frame, stop <-chan struct{}, deadline func() (time.Time, <-chan struct{})) error {
	if atomic.LoadInt32(&m.closed) != 0 {
		return ErrTunnelClosed
	}
	if len(f.payload) > maxFramePayloadSize {
		return ErrInvalidChannel
	}
	if f.payload != nil {
		f.payload = append([]byte(nil), f.payload...)
	}
	queue := m.writeCh
	if f.flags == flagCRD || f.flags == flagRST || (f.flags != 0 && f.id == controlChannelID) {
		queue = m.controlCh
	}
	var controlTimeout <-chan time.Time
	if queue == m.controlCh {
		wait := defaultControlEnqueueTimeout
		if m.heartbeatInterval > 0 && m.heartbeatInterval < wait {
			wait = m.heartbeatInterval
		}
		// Bound the whole control enqueue, including caller deadline changes,
		// so a stopped peer cannot also stop heartbeat expiry and PONG handling.
		timer := time.NewTimer(wait)
		defer timer.Stop()
		controlTimeout = timer.C
	}
	for {
		until, changed := deadline()
		var timer *time.Timer
		var timerCh <-chan time.Time
		if !until.IsZero() {
			remaining := time.Until(until)
			if remaining <= 0 {
				return os.ErrDeadlineExceeded
			}
			timer = time.NewTimer(remaining)
			timerCh = timer.C
		}
		select {
		case queue <- f:
			if timer != nil {
				timer.Stop()
			}
			return nil
		case <-ctx.Done():
			if timer != nil {
				timer.Stop()
			}
			return ctx.Err()
		case <-stop:
			if timer != nil {
				timer.Stop()
			}
			return ErrChannelClosed
		case <-m.closeCh:
			if timer != nil {
				timer.Stop()
			}
			return ErrTunnelClosed
		case <-timerCh:
			return os.ErrDeadlineExceeded
		case <-controlTimeout:
			if timer != nil {
				timer.Stop()
			}
			m.shutdown(ErrFlowControlBlocked)
			return ErrFlowControlBlocked
		case <-changed:
			if timer != nil {
				timer.Stop()
			}
		}
	}
}
func writeFull(w io.Writer, p []byte) error {
	for len(p) > 0 {
		n, err := w.Write(p)
		if n < 0 || n > len(p) {
			return io.ErrShortWrite
		}
		p = p[n:]
		if err != nil {
			return err
		}
		if n == 0 {
			return io.ErrShortWrite
		}
	}
	return nil
}
func (m *multiplexer) writeLoop() {
	defer close(m.writeDone)
	for {
		var f frame
		select {
		case <-m.closeCh:
			return
		case f = <-m.controlCh:
		default:
			select {
			case <-m.closeCh:
				return
			case f = <-m.controlCh:
			case f = <-m.writeCh:
			}
		}
		var err error
		if f.flags == 0 {
			err = m.conn.Flush()
		} else {
			buf := make([]byte, frameHeaderSize+len(f.payload))
			binary.BigEndian.PutUint32(buf, uint32(len(buf)))
			buf[4] = byte(f.id)
			buf[5] = f.flags
			binary.BigEndian.PutUint64(buf[6:14], f.generation)
			copy(buf[frameHeaderSize:], f.payload)
			err = writeFull(m.conn, buf)
			if err == nil && f.flags == flagDATA && f.id != controlChannelID {
				m.bytesOut.Add(uint64(len(f.payload)))
				if m.onActivity != nil {
					m.onActivity(uint64(len(f.payload)), 0)
				}
			}
		}
		if f.done != nil {
			f.done <- err
		}
		if err != nil {
			m.shutdown(err)
			return
		}
	}
}
func (m *multiplexer) readLoop() {
	defer close(m.readDone)
	header := make([]byte, frameHeaderSize)
	for {
		if _, err := io.ReadFull(m.conn, header); err != nil {
			m.shutdown(err)
			return
		}
		size := binary.BigEndian.Uint32(header)
		id, flags := ChannelID(header[4]), header[5]
		generation := binary.BigEndian.Uint64(header[6:14])
		if (id == 0) != (generation == 0) {
			m.shutdown(ErrInvalidChannel)
			return
		}
		if size < frameHeaderSize || size > wireChunkSize+frameHeaderSize {
			m.shutdown(ErrInvalidChannel)
			return
		}
		payload := make([]byte, int(size)-frameHeaderSize)
		if _, err := io.ReadFull(m.conn, payload); err != nil {
			m.shutdown(err)
			return
		}
		m.lastReceived.Store(time.Now().UnixNano())
		m.dispatchFrame(id, flags, payload, generation)
		if atomic.LoadInt32(&m.closed) != 0 {
			return
		}
	}
}
func (m *multiplexer) dropChannel(ch *channel, err error) {
	ch.finish(err)
	m.mu.Lock()
	if m.channels[ch.id] == ch {
		delete(m.channels, ch.id)
	}
	m.mu.Unlock()
}
func (m *multiplexer) dispatchFrame(id ChannelID, flags byte, payload []byte, generation uint64) {
	if id == controlChannelID {
		if flags != flagDATA || len(payload) != 1 {
			m.shutdown(ErrInvalidChannel)
			return
		}
		switch payload[0] {
		case ctrlPing:
			if err := m.enqueueFrame(0, flagDATA, []byte{ctrlPong}); err != nil {
				m.shutdown(err)
			}
		case ctrlPong:
		default:
			m.shutdown(ErrInvalidChannel)
		}
		return
	}
	m.mu.RLock()
	ch, exists := m.channels[id]
	previous := m.peerGenerations[id]
	m.mu.RUnlock()
	if exists && ch.generation != generation {
		if flags == flagSYN && generation > previous {
			m.shutdown(ErrInvalidChannel)
		}
		return
	}
	if flags == flagSYN && generation <= previous {
		return
	}
	if flags == flagSYN || flags == flagSYN|flagACK {
		if len(payload) != 4 {
			m.shutdown(ErrInvalidChannel)
			return
		}
		window := binary.BigEndian.Uint32(payload)
		if window == 0 || window > defaultChannelBufferMax {
			m.shutdown(ErrFlowControlBlocked)
			return
		}
		if flags&flagACK != 0 {
			if !exists {
				return
			}
			ch.mu.Lock()
			if ch.maxSendWindow != 0 {
				ch.mu.Unlock()
				m.shutdown(ErrInvalidChannel)
				return
			}
			ch.maxSendWindow = int32(window)
			atomic.StoreInt32(&ch.sendWindow, int32(window))
			ch.mu.Unlock()
			ch.signal()
			return
		}
		if !m.roleConfigured && !exists {
			m.mu.Lock()
			if len(m.channels) == 0 {
				m.initiator = uint8(id)&1 == 0
				if m.initiator {
					m.nextID = 1
				} else {
					m.nextID = 2
				}
			}
			m.mu.Unlock()
		}
		if exists || ((uint8(id)&1 == 1) == m.initiator) {
			m.shutdown(ErrInvalidChannel)
			return
		}
		m.mu.Lock()
		if len(m.channels) >= m.maxChannels {
			m.mu.Unlock()
			_ = m.enqueue(context.Background(), frame{id: id, generation: generation, flags: flagRST}, nil, noDeadline)
			return
		}
		ch = m.makeChannel(id)
		ch.readDeadline, ch.writeDeadline = m.sessionDeadline, m.sessionDeadline
		ch.generation = generation
		m.peerGenerations[id] = generation
		ch.maxSendWindow = int32(window)
		ch.sendWindow = int32(window)
		m.channels[id] = ch
		m.mu.Unlock()
		reply := make([]byte, 4)
		binary.BigEndian.PutUint32(reply, uint32(m.defaultRecvWindow))
		if err := m.enqueueFrame(id, flagSYN|flagACK, reply); err != nil {
			return
		}
		select {
		case m.acceptChan <- ch:
		default:
			m.dropChannel(ch, ErrChannelBusy)
			_ = m.enqueue(context.Background(), frame{id: id, generation: generation, flags: flagRST}, nil, noDeadline)
		}
		return
	}
	if !exists {
		if flags != flagRST && flags != flagFIN && flags != flagCRD {
			_ = m.enqueue(context.Background(), frame{id: id, generation: generation, flags: flagRST}, nil, noDeadline)
		}
		return
	}
	switch flags {
	case flagRST:
		m.dropChannel(ch, ErrChannelClosed)
	case flagFIN:
		if len(payload) != 0 {
			m.shutdown(ErrInvalidChannel)
			return
		}
		atomic.StoreInt32(&ch.remoteClose, 1)
		ch.readBuf.finish(nil)
		ch.signal()
		ch.releaseIfFinished()
	case flagCRD:
		if len(payload) != 4 {
			m.shutdown(ErrInvalidChannel)
			return
		}
		credit := binary.BigEndian.Uint32(payload)
		ch.mu.Lock()
		limit := ch.maxSendWindow
		ch.mu.Unlock()
		if credit == 0 || credit > uint32(limit) || atomic.AddInt32(&ch.sendWindow, int32(credit)) > limit {
			m.shutdown(ErrFlowControlBlocked)
			return
		}
		ch.signal()
	case flagDATA:
		if len(payload) > wireChunkSize || atomic.LoadInt32(&ch.remoteClose) != 0 || atomic.AddInt32(&ch.recvWindow, -int32(len(payload))) < 0 {
			m.shutdown(ErrFlowControlBlocked)
			return
		}
		if err := ch.readBuf.tryWrite(payload); err != nil {
			m.shutdown(err)
			return
		}
		m.bytesIn.Add(uint64(len(payload)))
		if m.onActivity != nil {
			m.onActivity(0, uint64(len(payload)))
		}
	default:
		m.shutdown(ErrInvalidChannel)
	}
}
func (ch *channel) ID() ChannelID { return ch.id }
func (ch *channel) signal() {
	select {
	case ch.readWaiting <- struct{}{}:
	default:
	}
}
func (ch *channel) deadline(read bool) time.Time {
	d, _ := ch.deadlineState(read)
	return d
}
func (ch *channel) deadlineState(read bool) (time.Time, <-chan struct{}) {
	ch.mu.Lock()
	defer ch.mu.Unlock()
	if read {
		return ch.readDeadline, ch.deadlineChanged
	}
	return ch.writeDeadline, ch.deadlineChanged
}
func (ch *channel) Read(p []byte) (int, error) {
	ch.readMu.Lock()
	defer ch.readMu.Unlock()
	n, err := ch.readBuf.read(p, func() time.Time { return ch.deadline(true) }, ch.closeCh)
	if n > 0 && atomic.LoadInt32(&ch.remoteClose) == 0 {
		atomic.AddInt32(&ch.recvWindow, int32(n))
		payload := make([]byte, 4)
		binary.BigEndian.PutUint32(payload, uint32(n))
		if e := ch.mux.enqueue(context.Background(), frame{id: ch.id, generation: ch.generation, flags: flagCRD, payload: payload}, ch.closeCh, func() (time.Time, <-chan struct{}) { return ch.deadlineState(true) }); e != nil {
			ch.Close()
			if err == nil {
				err = e
			}
		}
	}
	return n, err
}
func (ch *channel) Write(p []byte) (int, error) {
	ch.writeMu.Lock()
	defer ch.writeMu.Unlock()
	written := 0
	for written < len(p) {
		select {
		case <-ch.closeCh:
			return written, ErrChannelClosed
		case <-ch.writeClosed:
			return written, io.ErrClosedPipe
		case <-ch.mux.closeCh:
			return written, ErrTunnelClosed
		default:
		}
		if d := ch.deadline(false); !d.IsZero() && !time.Now().Before(d) {
			return written, os.ErrDeadlineExceeded
		}
		window := atomic.LoadInt32(&ch.sendWindow)
		if window == 0 {
			if err := waitChange(ch.readWaiting, ch.closeCh, ch.deadline(false)); err != nil {
				return written, err
			}
			continue
		}
		n := min(min(len(p)-written, wireChunkSize), int(window))
		atomic.AddInt32(&ch.sendWindow, -int32(n))
		if err := ch.mux.enqueue(context.Background(), frame{id: ch.id, generation: ch.generation, flags: flagDATA, payload: p[written : written+n]}, ch.closeCh, func() (time.Time, <-chan struct{}) { return ch.deadlineState(false) }); err != nil {
			atomic.AddInt32(&ch.sendWindow, int32(n))
			return written, err
		}
		written += n
	}
	return written, nil
}
func (ch *channel) finish(err error) {
	ch.closeOnce.Do(func() {
		ch.mu.Lock()
		ch.state = ChannelStateClosed
		ch.mu.Unlock()
		close(ch.closeCh)
		ch.readBuf.finish(err)
		ch.signal()
	})
}
func (ch *channel) releaseIfFinished() {
	select {
	case <-ch.writeClosed:
		if atomic.LoadInt32(&ch.remoteClose) != 0 {
			ch.mux.mu.Lock()
			if ch.mux.channels[ch.id] == ch {
				delete(ch.mux.channels, ch.id)
			}
			ch.mux.mu.Unlock()
		}
	default:
	}
}
func (ch *channel) CloseWrite() error {
	ch.writeMu.Lock()
	defer ch.writeMu.Unlock()
	var err error
	ch.writeOnce.Do(func() {
		err = ch.mux.enqueue(context.Background(), frame{id: ch.id, generation: ch.generation, flags: flagFIN}, ch.closeCh, func() (time.Time, <-chan struct{}) { return ch.deadlineState(false) })
		close(ch.writeClosed)
		ch.signal()
	})
	ch.releaseIfFinished()
	return err
}
func (ch *channel) Close() error {
	ch.mux.dropChannel(ch, ErrChannelClosed)
	select {
	case <-ch.mux.closeCh:
	case ch.mux.controlCh <- frame{id: ch.id, generation: ch.generation, flags: flagRST}:
	default:
		ch.mux.shutdown(ErrFlowControlBlocked)
	}
	return nil
}
func (ch *channel) Flush() error {
	ch.writeMu.Lock()
	defer ch.writeMu.Unlock()
	done := make(chan error, 1)
	err := ch.mux.enqueue(context.Background(), frame{done: done}, ch.closeCh, func() (time.Time, <-chan struct{}) { return ch.deadlineState(false) })
	if err != nil {
		return err
	}
	for {
		until, changed := ch.deadlineState(false)
		var timer *time.Timer
		var timerCh <-chan time.Time
		if !until.IsZero() {
			if time.Until(until) <= 0 {
				return os.ErrDeadlineExceeded
			}
			timer = time.NewTimer(time.Until(until))
			timerCh = timer.C
		}
		select {
		case err = <-done:
			if timer != nil {
				timer.Stop()
			}
			return err
		case <-ch.closeCh:
			if timer != nil {
				timer.Stop()
			}
			return ErrChannelClosed
		case <-ch.mux.closeCh:
			if timer != nil {
				timer.Stop()
			}
			return ErrTunnelClosed
		case <-timerCh:
			return os.ErrDeadlineExceeded
		case <-changed:
			if timer != nil {
				timer.Stop()
			}
		}
	}
}
func (ch *channel) LocalAddr() net.Addr  { return ch.mux.conn.LocalAddr() }
func (ch *channel) RemoteAddr() net.Addr { return ch.mux.conn.RemoteAddr() }
func (ch *channel) SetReadDeadline(t time.Time) error {
	ch.mu.Lock()
	ch.readDeadline = t
	close(ch.deadlineChanged)
	ch.deadlineChanged = make(chan struct{})
	ch.mu.Unlock()
	ch.readBuf.wake()
	return nil
}
func (ch *channel) SetWriteDeadline(t time.Time) error {
	ch.mu.Lock()
	ch.writeDeadline = t
	close(ch.deadlineChanged)
	ch.deadlineChanged = make(chan struct{})
	ch.mu.Unlock()
	ch.signal()
	return nil
}
func min(a, b int) int {
	if a < b {
		return a
	}
	return b
}

var _ Channel = (*channel)(nil)

func (m *multiplexer) failure() error { m.mu.RLock(); defer m.mu.RUnlock(); return m.err }
func (m *multiplexer) heartbeatLoop() {
	ticker := time.NewTicker(m.heartbeatInterval)
	defer ticker.Stop()
	for {
		select {
		case <-m.closeCh:
			return
		case <-ticker.C:
			if time.Since(time.Unix(0, m.lastReceived.Load())) > m.heartbeatTimeout {
				m.shutdown(ErrSessionExpired)
				return
			}
			if err := m.enqueueFrame(controlChannelID, flagDATA, []byte{ctrlPing}); err != nil {
				m.shutdown(err)
				return
			}
		}
	}
}
