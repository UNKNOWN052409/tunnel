package forward

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"io"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/fabric/fabric-runtime/pkg/runtime/tunnel"
)

type fixtureStream struct {
	reader io.Reader
	write  func([]byte) (int, error)
	done   chan struct{}
	once   sync.Once
}

func (s *fixtureStream) Read(p []byte) (int, error) {
	if s.reader != nil {
		return s.reader.Read(p)
	}
	<-s.done
	return 0, net.ErrClosed
}
func (s *fixtureStream) Write(p []byte) (int, error) {
	if s.write != nil {
		return s.write(p)
	}
	return len(p), nil
}
func (s *fixtureStream) Close() error { s.once.Do(func() { close(s.done) }); return nil }

func TestBridgePreservesPartialWritesAndErrors(t *testing.T) {
	left := &fixtureStream{reader: bytes.NewReader([]byte("payload")), done: make(chan struct{})}
	right := &fixtureStream{done: make(chan struct{}), write: func(p []byte) (int, error) { return 3, io.ErrUnexpectedEOF }}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	metrics := newCounters("test", "local", "remote")
	copied, err := bridge(ctx, left, right, metrics)
	if !errors.Is(err, io.ErrUnexpectedEOF) {
		t.Fatalf("lost write error: %v", err)
	}
	if copied.LeftToRight != 3 || copied.RightToLeft != 0 || metrics.get().BytesToUpstream != 3 {
		t.Fatalf("partial-write counts: %+v %+v", copied, metrics.get())
	}
	for _, stream := range []*fixtureStream{left, right} {
		select {
		case <-stream.done:
		default:
			t.Fatal("bridge did not close a stream")
		}
	}
}

func TestBridgeCancellationInterruptsBlockedNetworkCopies(t *testing.T) {
	left, leftPeer := net.Pipe()
	right, rightPeer := net.Pipe()
	defer leftPeer.Close()
	defer rightPeer.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	done := make(chan error, 1)
	go func() { _, err := Bridge(ctx, left, right); done <- err }()
	select {
	case err := <-done:
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("cancellation cause: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("blocked copies outlived their context")
	}
	for _, peer := range []net.Conn{leftPeer, rightPeer} {
		_ = peer.SetReadDeadline(time.Now().Add(time.Second))
		var one [1]byte
		if _, err := peer.Read(one[:]); !errors.Is(err, io.EOF) {
			t.Fatalf("peer was not closed: %v", err)
		}
	}
}

func TestBridgeRejectsMissingHalfClose(t *testing.T) {
	left := &fixtureStream{reader: bytes.NewReader(nil), done: make(chan struct{})}
	right := &fixtureStream{done: make(chan struct{})}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if _, err := Bridge(ctx, left, right); !errors.Is(err, ErrHalfCloseUnsupported) {
		t.Fatalf("missing half close hidden: %v", err)
	}
}

// No network behavior is mocked in the end-to-end tests. This fixture isolates framing validation.
type wireFixture struct {
	tunnel.Channel
	reader              io.Reader
	output              bytes.Buffer
	maxWrite            int
	halfCloses, flushes int
}

func (w *wireFixture) Read(p []byte) (int, error) { return w.reader.Read(p) }
func (w *wireFixture) Write(p []byte) (int, error) {
	if w.maxWrite > 0 && len(p) > w.maxWrite {
		p = p[:w.maxWrite]
	}
	return w.output.Write(p)
}
func (w *wireFixture) CloseWrite() error                { w.halfCloses++; return nil }
func (w *wireFixture) Flush() error                     { w.flushes++; return nil }
func (w *wireFixture) SetReadDeadline(time.Time) error  { return nil }
func (w *wireFixture) SetWriteDeadline(time.Time) error { return nil }
func (w *wireFixture) Close() error                     { return nil }

func recordBytes(kind byte, size uint32, payload []byte) []byte {
	result := make([]byte, 5+len(payload))
	result[0] = kind
	binary.BigEndian.PutUint32(result[1:], size)
	copy(result[5:], payload)
	return result
}

func TestFramingRejectsTruncationAndInvalidLengths(t *testing.T) {
	tests := []struct {
		name     string
		wire     []byte
		expected error
	}{
		{"missing-end-marker", nil, io.ErrUnexpectedEOF},
		{"partial-header", []byte{dataRecord, 0}, io.ErrUnexpectedEOF},
		{"oversize-frame", recordBytes(dataRecord, streamChunk+1, nil), ErrStreamProtocol},
		{"zero-data", recordBytes(dataRecord, 0, nil), ErrStreamProtocol},
		{"truncated-payload", recordBytes(dataRecord, 4, []byte("abc")), io.ErrUnexpectedEOF},
		{"data-without-eof", recordBytes(dataRecord, 3, []byte("abc")), io.ErrUnexpectedEOF},
		{"invalid-eof", recordBytes(eofRecord, 1, nil), ErrStreamProtocol},
		{"remote-error", recordBytes(errorRecord, 0, nil), ErrRemoteStream},
		{"invalid-kind", recordBytes(99, 0, nil), ErrStreamProtocol},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			fixture := &wireFixture{reader: bytes.NewReader(test.wire)}
			_, err := io.ReadAll(newFramedStream(fixture))
			if !errors.Is(err, test.expected) {
				t.Fatalf("got %v, want %v", err, test.expected)
			}
		})
	}
}

func TestFramingHandlesShortWritesAndHalfCloseOnce(t *testing.T) {
	wire := &wireFixture{maxWrite: 3}
	stream := newFramedStream(wire)
	payload := bytes.Repeat([]byte("multiple-chunks"), 3000)
	n, err := stream.Write(payload)
	if err != nil || n != len(payload) {
		t.Fatalf("write: n=%d err=%v", n, err)
	}
	if err := stream.CloseWrite(); err != nil {
		t.Fatal(err)
	}
	if err := stream.CloseWrite(); err != nil {
		t.Fatal(err)
	}
	if wire.halfCloses != 1 || wire.flushes != 1 {
		t.Fatalf("half close count=%d flush count=%d", wire.halfCloses, wire.flushes)
	}
	receiver := newFramedStream(&wireFixture{reader: bytes.NewReader(wire.output.Bytes())})
	result, err := io.ReadAll(receiver)
	if err != nil || !bytes.Equal(result, payload) {
		t.Fatalf("framing round trip: len=%d err=%v", len(result), err)
	}
	if _, err := stream.Write([]byte("too late")); !errors.Is(err, io.ErrClosedPipe) {
		t.Fatalf("write after half close: %v", err)
	}
}

func TestErrorRecordIsBoundedAndOmitsSensitiveErrorText(t *testing.T) {
	wire := &wireFixture{}
	stream := newFramedStream(wire)
	if err := stream.CloseWithError(errors.New("private destination and credential")); err != nil {
		t.Fatal(err)
	}
	if len(wire.output.Bytes()) != 5 || wire.flushes != 1 {
		t.Fatalf("unexpected error signaling size=%d flushes=%d", wire.output.Len(), wire.flushes)
	}
	if _, err := io.ReadAll(newFramedStream(&wireFixture{reader: bytes.NewReader(wire.output.Bytes())})); !errors.Is(err, ErrRemoteStream) {
		t.Fatalf("missing remote failure: %v", err)
	}
}
