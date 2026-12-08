package tunnel

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"io"
	"os"
	"sync/atomic"
	"testing"
	"time"
)

func TestWriteAndFlushDeadlineChangesInterruptBlockedOperations(t *testing.T) {
	for _, operation := range []string{"write queue", "flush completion"} {
		t.Run(operation, func(t *testing.T) {
			a, b := newPipeConn()
			defer b.Close()
			m := newMultiplexer(a)
			defer m.Close()
			ch := m.makeChannel(1)
			ch.sendWindow = 1
			if operation == "write queue" {
				for i := 0; i < cap(m.writeCh); i++ {
					m.writeCh <- frame{}
				}
			}
			done := make(chan error, 1)
			go func() {
				if operation == "write queue" {
					_, err := ch.Write([]byte{1})
					done <- err
				} else {
					done <- ch.Flush()
				}
			}()
			ch.SetWriteDeadline(time.Now().Add(20 * time.Millisecond))
			select {
			case err := <-done:
				if !errors.Is(err, os.ErrDeadlineExceeded) {
					t.Fatalf("deadline returned %v", err)
				}
			case <-time.After(time.Second):
				t.Fatal("deadline change left operation blocked")
			}
		})
	}
}

func TestChannelCloseDoesNotWaitForWritablePeer(t *testing.T) {
	a, b := newPipeConn()
	defer b.Close()
	m := newMultiplexer(a)
	defer m.Close()
	ch := m.makeChannel(1)
	for i := 0; i < cap(m.controlCh); i++ {
		m.controlCh <- frame{}
	}
	done := make(chan error, 1)
	go func() { done <- ch.Close() }()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("Close waited for an unread peer")
	}
	if atomic.LoadInt32(&m.closed) == 0 {
		t.Fatal("saturated reset queue left remote operation unbounded")
	}
}

func TestRecycledChannelRejectsPreviousGenerationFrames(t *testing.T) {
	a, b := newPipeConn()
	defer b.Close()
	m := newMultiplexer(a, WithMultiplexerInitiator(true))
	defer m.Close()
	previous, err := m.OpenChannel(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	m.dropChannel(previous, ErrChannelClosed)
	m.nextID = uint8(previous.id)
	current, err := m.OpenChannel(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if current.id != previous.id || current.generation == previous.generation {
		t.Fatal("ID reuse lacks a distinct generation")
	}
	current.maxSendWindow = 10
	credit := make([]byte, 4)
	binary.BigEndian.PutUint32(credit, 10)
	for _, f := range []struct {
		flag byte
		data []byte
	}{{flagCRD, credit}, {flagRST, nil}, {flagFIN, nil}, {flagDATA, []byte("stale")}} {
		m.dispatchFrame(current.id, f.flag, f.data, previous.generation)
	}
	if atomic.LoadInt32(&current.sendWindow) != 0 || atomic.LoadInt32(&current.remoteClose) != 0 || current.readBuf.Len() != 0 {
		t.Fatal("stale traffic changed a new channel")
	}
	if m.channels[current.id] != current || atomic.LoadInt32(&m.closed) != 0 {
		t.Fatal("stale reset affected the new channel or connection")
	}
}

func TestHalfCloseAndChannelReusePreserveStreamIsolation(t *testing.T) {
	a, b := newPipeConn()
	ma, mb := newMultiplexer(a, WithMultiplexerInitiator(true)), newMultiplexer(b, WithMultiplexerInitiator(false))
	ma.Start()
	mb.Start()
	defer ma.Close()
	defer mb.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	for i := 0; i < 300; i++ {
		ca, err := ma.OpenChannel(ctx)
		if err != nil {
			t.Fatal(err)
		}
		cb, err := mb.AcceptChannel(ctx)
		if err != nil {
			t.Fatal(err)
		}
		ca.SetReadDeadline(time.Now().Add(time.Second))
		ca.SetWriteDeadline(time.Now().Add(time.Second))
		cb.SetReadDeadline(time.Now().Add(time.Second))
		cb.SetWriteDeadline(time.Now().Add(time.Second))
		request := []byte{byte(i), byte(i >> 8), 1, 2, 3}
		response := []byte{byte(i), byte(i >> 8), 4, 5, 6}
		if _, err = ca.Write(request); err != nil {
			t.Fatal(err)
		}
		if err = ca.CloseWrite(); err != nil {
			t.Fatal(err)
		}
		got, err := io.ReadAll(cb)
		if err != nil || !bytes.Equal(got, request) {
			t.Fatalf("request %d: %x %v", i, got, err)
		}
		if _, err = cb.Write(response); err != nil {
			t.Fatal(err)
		}
		if err = cb.CloseWrite(); err != nil {
			t.Fatal(err)
		}
		got, err = io.ReadAll(ca)
		if err != nil || !bytes.Equal(got, response) {
			t.Fatalf("response %d: %x %v", i, got, err)
		}
		ca.Close()
		cb.Close()
	}
}

func TestSimultaneousChannelOpenUsesSeparateIdentifiers(t *testing.T) {
	a, b := newPipeConn()
	ma, mb := newMultiplexer(a, WithMultiplexerInitiator(true)), newMultiplexer(b, WithMultiplexerInitiator(false))
	ma.Start()
	mb.Start()
	defer ma.Close()
	defer mb.Close()
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	type opened struct {
		ch  *channel
		err error
	}
	x, y := make(chan opened, 1), make(chan opened, 1)
	go func() { ch, e := ma.OpenChannel(ctx); x <- opened{ch, e} }()
	go func() { ch, e := mb.OpenChannel(ctx); y <- opened{ch, e} }()
	left, right := <-x, <-y
	if left.err != nil || right.err != nil {
		t.Fatalf("open: %v %v", left.err, right.err)
	}
	if left.ch.id == right.ch.id {
		t.Fatal("simultaneous opens collided")
	}
	fromRight, e := ma.AcceptChannel(ctx)
	if e != nil {
		t.Fatal(e)
	}
	fromLeft, e := mb.AcceptChannel(ctx)
	if e != nil {
		t.Fatal(e)
	}
	if fromRight.id != right.ch.id || fromLeft.id != left.ch.id {
		t.Fatal("channel ownership crossed")
	}
}

func TestReceiveCreditIsReturnedOnlyAfterConsumption(t *testing.T) {
	a, b := newPipeConn()
	ma, mb := newMultiplexer(a, WithDefaultRecvWindow(32768)), newMultiplexer(b, WithDefaultRecvWindow(32768))
	ma.Start()
	mb.Start()
	defer ma.Close()
	defer mb.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	ca, e := ma.OpenChannel(ctx)
	if e != nil {
		t.Fatal(e)
	}
	cb, e := mb.AcceptChannel(ctx)
	if e != nil {
		t.Fatal(e)
	}
	payload := bytes.Repeat([]byte{0x71}, 65536)
	done := make(chan error, 1)
	go func() { _, err := ca.Write(payload); done <- err }()
	for cb.readBuf.Len() < 32768 {
		select {
		case e := <-done:
			t.Fatalf("writer escaped credit bound: %v", e)
		case <-ctx.Done():
			t.Fatal("credit window did not fill")
		case <-time.After(time.Millisecond):
		}
	}
	select {
	case e := <-done:
		t.Fatalf("unconsumed bytes produced credit: %v", e)
	default:
	}
	if cb.readBuf.Len() > 32768 {
		t.Fatal("receive buffer exceeded advertised window")
	}
	cb.SetReadDeadline(time.Now().Add(time.Second))
	got := make([]byte, len(payload))
	if _, e = io.ReadFull(cb, got); e != nil || !bytes.Equal(got, payload) {
		t.Fatalf("read after backpressure: %v", e)
	}
	if e = <-done; e != nil {
		t.Fatal(e)
	}
}

func TestMalformedFrameCannotAllocateAdvertisedPayload(t *testing.T) {
	a, b := newPipeConn()
	m := newMultiplexer(a)
	m.Start()
	defer m.Close()
	defer b.Close()
	header := make([]byte, frameHeaderSize)
	binary.BigEndian.PutUint32(header, 0x7fffffff)
	header[4] = 1
	header[5] = flagDATA
	binary.BigEndian.PutUint64(header[6:], 1)
	if _, e := b.Write(header); e != nil {
		t.Fatal(e)
	}
	select {
	case <-m.closeCh:
	case <-time.After(time.Second):
		t.Fatal("oversized frame was not rejected before payload read")
	}
}

type shortFrameWriter struct{ bytes.Buffer }

func (w *shortFrameWriter) Write(p []byte) (int, error) {
	if len(p) > 3 {
		p = p[:3]
	}
	return w.Buffer.Write(p)
}
func TestFrameWriterPreservesBytesAcrossPartialWrites(t *testing.T) {
	w := new(shortFrameWriter)
	p := bytes.Repeat([]byte("abcdefg"), 100)
	if e := writeFull(w, p); e != nil || !bytes.Equal(w.Bytes(), p) {
		t.Fatalf("partial writes lost bytes: %v", e)
	}
}

func TestFlushBarrierCannotOvertakeQueuedPayload(t *testing.T) {
	a, b := newPipeConn()
	defer b.Close()
	m := newMultiplexer(a)
	defer m.Close()
	ch := m.makeChannel(1)
	ch.generation = 1
	ch.sendWindow = defaultSendWindow
	m.channels[ch.id] = ch
	payload := bytes.Repeat([]byte("ordered-data"), 4096)
	if n, err := ch.Write(payload); err != nil || n != len(payload) {
		t.Fatalf("enqueue %d %v", n, err)
	}
	flushed := make(chan error, 1)
	go func() { flushed <- ch.Flush() }()
	deadline := time.After(time.Second)
	for len(m.writeCh) < 4 && len(m.controlCh) == 0 {
		select {
		case <-deadline:
			t.Fatal("barrier was not queued")
		case <-time.After(time.Millisecond):
		}
	}
	m.Start()
	select {
	case err := <-flushed:
		t.Fatalf("Flush overtook unread payload: %v", err)
	case <-time.After(20 * time.Millisecond):
	}
	got := make([]byte, 0, len(payload))
	for len(got) < len(payload) {
		header := make([]byte, frameHeaderSize)
		if _, err := io.ReadFull(b, header); err != nil {
			t.Fatal(err)
		}
		size := int(binary.BigEndian.Uint32(header)) - frameHeaderSize
		if size < 0 || size > wireChunkSize || header[5] != flagDATA {
			t.Fatalf("invalid data frame size=%d flags=%d", size, header[5])
		}
		body := make([]byte, size)
		if _, err := io.ReadFull(b, body); err != nil {
			t.Fatal(err)
		}
		got = append(got, body...)
	}
	if !bytes.Equal(got, payload) {
		t.Fatal("flush lost payload")
	}
	select {
	case err := <-flushed:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(time.Second):
		t.Fatal("Flush did not finish after payload")
	}
}
