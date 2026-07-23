package tunnel

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"sync"
	"sync/atomic"
	"time"
)

const (
	frameHeaderSize                = 6
	controlChannelID     ChannelID = 0
	minDataChannelID     ChannelID = 1
	maxFramePayloadSize            = 16 * 1024 * 1024
	defaultReceiveWindow           = 256 * 1024
	defaultSendWindow              = 64 * 1024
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

type channel struct {
	mu            sync.Mutex
	id            ChannelID
	state         ChannelState
	mux           *multiplexer
	readBuf       *bytesBuffer
	readMu        sync.Mutex
	readDeadline  time.Time
	readWaiting   chan struct{}
	writeMu       sync.Mutex
	writeDeadline time.Time
	sendWindow    int32
	recvWindow    int32
	closeOnce     sync.Once
	closeCh       chan struct{}
	remoteClose   int32
}

type bytesBuffer struct {
	mu        sync.Mutex
	cond      *sync.Cond
	buf       []byte
	closed    bool
	maxSize   int // 0 = unlimited
	highWater int // above this, backpressure activates
}

func newBytesBuffer() *bytesBuffer {
	b := &bytesBuffer{}
	b.cond = sync.NewCond(&b.mu)
	return b
}

// WithMaxSize sets the maximum buffer size. When the buffer exceeds this,
// writes block until space is available or the buffer is closed.
// A maxSize of 0 means unlimited (default).
func (b *bytesBuffer) WithMaxSize(max int) *bytesBuffer {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.maxSize = max
	if max > 0 {
		b.highWater = max * 3 / 4 // 75% threshold for backpressure
	}
	return b
}

// Len returns the current buffer length.
func (b *bytesBuffer) Len() int {
	b.mu.Lock()
	defer b.mu.Unlock()
	return len(b.buf)
}

// AboveHighWater returns true if the buffer content exceeds the high-water mark.
func (b *bytesBuffer) AboveHighWater() bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.maxSize <= 0 {
		return false
	}
	return len(b.buf) >= b.highWater
}

func (b *bytesBuffer) Write(data []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.closed {
		return 0, errors.New("buffer: closed")
	}
	// If maxSize is set, wait until there's room for the data.
	// This naturally provides backpressure to the sender via credit flow control.
	if b.maxSize > 0 && len(data) > 0 {
		for len(b.buf)+len(data) > b.maxSize && !b.closed {
			b.cond.Wait()
		}
		if b.closed {
			return 0, errors.New("buffer: closed")
		}
	}
	b.buf = append(b.buf, data...)
	b.cond.Signal()
	return len(data), nil
}

func (b *bytesBuffer) Read(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	for len(b.buf) == 0 {
		if b.closed {
			return 0, io.EOF
		}
		b.cond.Wait()
	}
	n := copy(p, b.buf)
	b.buf = b.buf[n:]
	return n, nil
}

func (b *bytesBuffer) Close() error {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.closed = true
	b.cond.Broadcast()
	return nil
}

type frame struct {
	id      ChannelID
	flags   byte
	payload []byte
}

type multiplexer struct {
	conn              Conn
	closeCh           chan struct{}
	closed            int32
	mu                sync.RWMutex
	channels          map[ChannelID]*channel
	nextID            uint8
	acceptChan        chan *channel
	defaultSendWindow int32
	defaultRecvWindow int32
	writeCh           chan frame
	readDone          chan struct{}
	writeDone         chan struct{}
}

func newMultiplexer(conn Conn, opts ...MultiplexerOption) *multiplexer {
	m := &multiplexer{
		conn:              conn,
		closeCh:           make(chan struct{}),
		channels:          make(map[ChannelID]*channel),
		nextID:            1,
		acceptChan:        make(chan *channel, 64),
		defaultSendWindow: defaultSendWindow,
		defaultRecvWindow: defaultReceiveWindow,
		writeCh:           make(chan frame, 256),
		readDone:          make(chan struct{}),
		writeDone:         make(chan struct{}),
	}
	for _, o := range opts {
		o(m)
	}
	return m
}

type MultiplexerOption func(*multiplexer)

func WithDefaultSendWindow(size int) MultiplexerOption {
	return func(m *multiplexer) { m.defaultSendWindow = int32(size) }
}

func WithDefaultRecvWindow(size int) MultiplexerOption {
	return func(m *multiplexer) { m.defaultRecvWindow = int32(size) }
}

func (m *multiplexer) Start() {
	go m.readLoop()
	go m.writeLoop()
}

func (m *multiplexer) OpenChannel(ctx context.Context) (*channel, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	if atomic.LoadInt32(&m.closed) != 0 {
		return nil, ErrTunnelClosed
	}

	id := m.findAvailableID()
	if id == 0 {
		return nil, fmt.Errorf("multiplexer: no available channel IDs")
	}

	ch := &channel{
		id:          ChannelID(id),
		state:       ChannelStateNew,
		mux:         m,
		readBuf:     newBytesBuffer().WithMaxSize(defaultChannelBufferMax),
		sendWindow:  atomic.LoadInt32(&m.defaultSendWindow),
		recvWindow:  atomic.LoadInt32(&m.defaultRecvWindow),
		closeCh:     make(chan struct{}),
		readWaiting: make(chan struct{}, 1),
	}

	if err := m.enqueueFrame(ch.id, flagSYN, nil); err != nil {
		return nil, err
	}

	ch.state = ChannelStateOpen
	m.channels[ch.id] = ch
	m.nextID = uint8(id) + 1

	return ch, nil
}

func (m *multiplexer) AcceptChannel(ctx context.Context) (*channel, error) {
	select {
	case ch := <-m.acceptChan:
		return ch, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-m.closeCh:
		return nil, ErrTunnelClosed
	}
}

func (m *multiplexer) Close() error {
	if !atomic.CompareAndSwapInt32(&m.closed, 0, 1) {
		return ErrTunnelClosed
	}
	close(m.closeCh)

	m.mu.Lock()
	for id, ch := range m.channels {
		ch.closeOnce.Do(func() { close(ch.closeCh) })
		delete(m.channels, id)
	}
	m.mu.Unlock()

	// Close the underlying connection to unblock read/write loops
	m.conn.Close()

	<-m.readDone
	<-m.writeDone
	return nil
}

func (m *multiplexer) findAvailableID() uint8 {
	start := m.nextID
	id := start
	for {
		if id == 0 {
			id = 1
		}
		if _, exists := m.channels[ChannelID(id)]; !exists {
			return id
		}
		id++
		if id == start {
			return 0
		}
	}
}

func (m *multiplexer) enqueueFrame(id ChannelID, flags byte, payload []byte) error {
	if atomic.LoadInt32(&m.closed) != 0 {
		return ErrTunnelClosed
	}
	f := frame{id: id, flags: flags}
	if len(payload) > 0 {
		f.payload = make([]byte, len(payload))
		copy(f.payload, payload)
	}
	select {
	case m.writeCh <- f:
		return nil
	case <-m.closeCh:
		return ErrTunnelClosed
	}
}

func (m *multiplexer) writeLoop() {
	defer close(m.writeDone)
	for {
		select {
		case <-m.closeCh:
			return
		case f := <-m.writeCh:
			payloadLen := len(f.payload)
			frameLen := frameHeaderSize + payloadLen
			if frameLen > maxFramePayloadSize+frameHeaderSize {
				continue
			}
			buf := make([]byte, frameLen)
			binary.BigEndian.PutUint32(buf[0:4], uint32(frameLen))
			buf[4] = byte(f.id)
			buf[5] = f.flags
			if payloadLen > 0 {
				copy(buf[frameHeaderSize:], f.payload)
			}
			if _, err := m.conn.Write(buf); err != nil {
				return
			}
		}
	}
}

func (m *multiplexer) readLoop() {
	defer close(m.readDone)
	headerBuf := make([]byte, frameHeaderSize)
	for {
		select {
		case <-m.closeCh:
			return
		default:
		}
		if _, err := io.ReadFull(m.conn, headerBuf); err != nil {
			m.notifyClose()
			return
		}
		frameLen := binary.BigEndian.Uint32(headerBuf[0:4])
		channelID := ChannelID(headerBuf[4])
		flags := headerBuf[5]
		if int(frameLen) < frameHeaderSize || int(frameLen) > maxFramePayloadSize+frameHeaderSize {
			return
		}
		payloadLen := int(frameLen) - frameHeaderSize
		var payload []byte
		if payloadLen > 0 {
			payload = make([]byte, payloadLen)
			if _, err := io.ReadFull(m.conn, payload); err != nil {
				return
			}
		}
		m.dispatchFrame(channelID, flags, payload)
	}
}

func (m *multiplexer) notifyClose() {
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, ch := range m.channels {
		select {
		case ch.readWaiting <- struct{}{}:
		default:
		}
	}
}

func (m *multiplexer) dispatchFrame(id ChannelID, flags byte, payload []byte) {
	m.mu.Lock()
	ch, exists := m.channels[id]
	m.mu.Unlock()

	if flags&flagSYN != 0 {
		newCh := &channel{
			id:          id,
			state:       ChannelStateOpen,
			mux:         m,
			readBuf:     newBytesBuffer().WithMaxSize(defaultChannelBufferMax),
			sendWindow:  atomic.LoadInt32(&m.defaultSendWindow),
			recvWindow:  atomic.LoadInt32(&m.defaultRecvWindow),
			closeCh:     make(chan struct{}),
			readWaiting: make(chan struct{}, 1),
		}
		m.mu.Lock()
		if _, exists := m.channels[id]; !exists {
			m.channels[id] = newCh
			m.mu.Unlock()
			m.enqueueFrame(id, flagSYN|flagACK, nil)
			select {
			case m.acceptChan <- newCh:
			default:
				newCh.closeOnce.Do(func() { close(newCh.closeCh) })
				m.enqueueFrame(id, flagRST, nil)
				m.mu.Lock()
				delete(m.channels, id)
				m.mu.Unlock()
			}
		} else {
			m.mu.Unlock()
		}
		return
	}

	if !exists {
		m.enqueueFrame(id, flagRST, nil)
		return
	}

	switch {
	case flags&flagRST != 0:
		ch.closeOnce.Do(func() { close(ch.closeCh) })
		ch.readBuf.Close()
		ch.state = ChannelStateReset
		m.mu.Lock()
		delete(m.channels, id)
		m.mu.Unlock()

	case flags&flagFIN != 0:
		ch.state = ChannelStateClosed
		ch.readBuf.Close()
		m.enqueueFrame(id, flagFIN|flagACK, nil)
		atomic.StoreInt32(&ch.remoteClose, 1)
		m.mu.Lock()
		delete(m.channels, id)
		m.mu.Unlock()

	case flags&flagCRD != 0:
		if len(payload) >= 4 {
			credits := int32(binary.BigEndian.Uint32(payload[0:4]))
			atomic.AddInt32(&ch.sendWindow, credits)
			select {
			case ch.readWaiting <- struct{}{}:
			default:
			}
		}

	case flags&flagDATA != 0:
		ch.readBuf.Write(payload)
		remaining := atomic.AddInt32(&ch.recvWindow, -int32(len(payload)))
		// Only grant more credits if the channel's read buffer is below the
		// high-water mark. If the consumer is slow (buffer backed up), we
		// withhold credits to create backpressure on the sender, preventing
		// unbounded memory growth (FCTR-019).
		if remaining < atomic.LoadInt32(&m.defaultRecvWindow)/2 && !ch.readBuf.AboveHighWater() {
			creditBuf := make([]byte, 4)
			binary.BigEndian.PutUint32(creditBuf[0:4], uint32(m.defaultRecvWindow))
			m.enqueueFrame(id, flagCRD, creditBuf)
			atomic.StoreInt32(&ch.recvWindow, m.defaultRecvWindow)
		}
	}
}

func (ch *channel) ID() ChannelID { return ch.id }

func (ch *channel) Read(p []byte) (int, error) {
	select {
	case <-ch.closeCh:
		return 0, io.EOF
	default:
	}
	n, err := ch.readBuf.Read(p)
	if err != nil {
		select {
		case <-ch.closeCh:
			return n, io.EOF
		default:
		}
	}
	return n, err
}

func (ch *channel) Write(p []byte) (int, error) {
	select {
	case <-ch.closeCh:
		return 0, ErrChannelClosed
	default:
	}
	maxSend := min(len(p), maxFramePayloadSize)
	for {
		window := atomic.LoadInt32(&ch.sendWindow)
		if window >= int32(maxSend) {
			break
		}
		select {
		case <-ch.readWaiting:
			continue
		case <-ch.closeCh:
			return 0, ErrChannelClosed
		case <-time.After(30 * time.Second):
			return 0, ErrFlowControlBlocked
		}
	}
	atomic.AddInt32(&ch.sendWindow, -int32(maxSend))
	if err := ch.mux.enqueueFrame(ch.id, flagDATA, p[:maxSend]); err != nil {
		return 0, err
	}
	return maxSend, nil
}

func (ch *channel) Close() error {
	ch.closeOnce.Do(func() { close(ch.closeCh) })
	ch.mux.enqueueFrame(ch.id, flagFIN, nil)
	ch.state = ChannelStateClosed
	ch.readBuf.Close()
	return nil
}

func (ch *channel) Flush() error         { return nil }
func (ch *channel) LocalAddr() net.Addr  { return ch.mux.conn.LocalAddr() }
func (ch *channel) RemoteAddr() net.Addr { return ch.mux.conn.RemoteAddr() }

func (ch *channel) SetReadDeadline(t time.Time) error {
	ch.mu.Lock()
	defer ch.mu.Unlock()
	ch.readDeadline = t
	return nil
}

func (ch *channel) SetWriteDeadline(t time.Time) error {
	ch.mu.Lock()
	defer ch.mu.Unlock()
	ch.writeDeadline = t
	return nil
}

func min(a, b int) int {
	if a < b {
		return a
	}
	return b
}

var _ Channel = (*channel)(nil)
