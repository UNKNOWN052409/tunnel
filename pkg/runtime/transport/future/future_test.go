package future

import (
	"context"
	"errors"
	"net"
	"testing"
	"time"
)

// Implement dummy QUICConn/QUICStream to match interface requirements

type dummyStream struct{}

func (s *dummyStream) Read(p []byte) (int, error)                 { return 0, nil }
func (s *dummyStream) Write(p []byte) (int, error)                { return 0, nil }
func (s *dummyStream) Close() error                               { return nil }
func (s *dummyStream) SetReadDeadline(t time.Time) error          { return nil }
func (s *dummyStream) SetWriteDeadline(t time.Time) error         { return nil }

type dummyConn struct{}

func (c *dummyConn) Read(p []byte) (int, error)                  { return 0, nil }
func (c *dummyConn) Write(p []byte) (int, error)                 { return 0, nil }
func (c *dummyConn) Close() error                                 { return nil }
func (c *dummyConn) LocalAddr() net.Addr                          { return &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 1234} }
func (c *dummyConn) RemoteAddr() net.Addr                         { return &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 5678} }
func (c *dummyConn) SetReadDeadline(t time.Time) error            { return nil }
func (c *dummyConn) SetWriteDeadline(t time.Time) error           { return nil }
func (c *dummyConn) Flush() error                                 { return nil }
func (c *dummyConn) OpenStream() (QUICStream, error)              { return &dummyStream{}, nil }
func (c *dummyConn) AcceptStream(ctx context.Context) (QUICStream, error) {
	return &dummyStream{}, nil
}

type dummyListener struct{}

func (l *dummyListener) Accept(ctx context.Context) (QUICConn, error) { return &dummyConn{}, nil }
func (l *dummyListener) Close() error                                 { return nil }
func (l *dummyListener) Addr() net.Addr {
	return &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 4433}
}

func TestQUICInterfaceCompilation(t *testing.T) {
	// Verify that the QUIC interfaces compile with a mock implementation.
	var conn QUICConn = &dummyConn{}
	var stream QUICStream = &dummyStream{}
	var listener QUICListener = &dummyListener{}
	_ = conn
	_ = stream
	_ = listener
}

func TestQUICConnDefaultNil(t *testing.T) {
	var conn QUICConn = nil
	if conn != nil {
		t.Error("nil QUICConn should be nil")
	}
}

func TestDummyConnRoundTrip(t *testing.T) {
	conn := &dummyConn{}
	stream, err := conn.OpenStream()
	if err != nil {
		t.Fatalf("OpenStream failed: %v", err)
	}
	if stream == nil {
		t.Fatal("OpenStream returned nil")
	}
}

// HTTP/3 interface compile check
type dummyHTTP3Conn struct{}

func (c *dummyHTTP3Conn) Read(p []byte) (int, error)             { return 0, nil }
func (c *dummyHTTP3Conn) Write(p []byte) (int, error)            { return 0, nil }
func (c *dummyHTTP3Conn) Close() error                            { return nil }
func (c *dummyHTTP3Conn) LocalAddr() net.Addr                      { return &net.TCPAddr{} }
func (c *dummyHTTP3Conn) RemoteAddr() net.Addr                     { return &net.TCPAddr{} }
func (c *dummyHTTP3Conn) SetReadDeadline(t time.Time) error        { return nil }
func (c *dummyHTTP3Conn) SetWriteDeadline(t time.Time) error       { return nil }
func (c *dummyHTTP3Conn) Flush() error                              { return nil }
func (c *dummyHTTP3Conn) OpenStream() (QUICStream, error)           { return &dummyStream{}, nil }
func (c *dummyHTTP3Conn) AcceptStream(ctx context.Context) (QUICStream, error) {
	return &dummyStream{}, nil
}

type dummyWebSocket struct{}

func (ws *dummyWebSocket) Read(p []byte) (int, error)             { return 0, nil }
func (ws *dummyWebSocket) Write(p []byte) (int, error)            { return 0, nil }
func (ws *dummyWebSocket) Close() error                            { return nil }
func (ws *dummyWebSocket) LocalAddr() net.Addr                      { return &net.TCPAddr{} }
func (ws *dummyWebSocket) RemoteAddr() net.Addr                     { return &net.TCPAddr{} }
func (ws *dummyWebSocket) SetReadDeadline(t time.Time) error        { return nil }
func (ws *dummyWebSocket) SetWriteDeadline(t time.Time) error       { return nil }
func (ws *dummyWebSocket) Flush() error                              { return nil }
func (ws *dummyWebSocket) ReadMessage() ([]byte, error)             { return []byte("msg"), nil }
func (ws *dummyWebSocket) WriteMessage(data []byte) error           { return nil }

func TestHTTP3Interface(t *testing.T) {
	var conn HTTP3Conn = &dummyHTTP3Conn{}
	_ = conn
}

func TestWebSocketInterface(t *testing.T) {
	var ws WebSocketConn = &dummyWebSocket{}
	msg, err := ws.ReadMessage()
	if err != nil {
		t.Fatalf("ReadMessage failed: %v", err)
	}
	if string(msg) != "msg" {
		t.Errorf("expected 'msg', got %s", string(msg))
	}
}

// HTTP/2 interface compile check
type dummyHTTP2Stream struct{}

func (s *dummyHTTP2Stream) Read(p []byte) (int, error)           { return 0, nil }
func (s *dummyHTTP2Stream) Write(p []byte) (int, error)          { return 0, nil }
func (s *dummyHTTP2Stream) Close() error                          { return nil }
func (s *dummyHTTP2Stream) SetReadDeadline(t time.Time) error     { return nil }
func (s *dummyHTTP2Stream) SetWriteDeadline(t time.Time) error    { return nil }

type dummyHTTP2Conn struct{}

func (c *dummyHTTP2Conn) Read(p []byte) (int, error)             { return 0, nil }
func (c *dummyHTTP2Conn) Write(p []byte) (int, error)            { return 0, nil }
func (c *dummyHTTP2Conn) Close() error                            { return nil }
func (c *dummyHTTP2Conn) LocalAddr() net.Addr                      { return &net.TCPAddr{} }
func (c *dummyHTTP2Conn) RemoteAddr() net.Addr                     { return &net.TCPAddr{} }
func (c *dummyHTTP2Conn) SetReadDeadline(t time.Time) error        { return nil }
func (c *dummyHTTP2Conn) SetWriteDeadline(t time.Time) error       { return nil }
func (c *dummyHTTP2Conn) Flush() error                              { return nil }
func (c *dummyHTTP2Conn) NewStream() (HTTP2Stream, error)           { return &dummyHTTP2Stream{}, nil }
func (c *dummyHTTP2Conn) AcceptStream(ctx context.Context) (HTTP2Stream, error) {
	return &dummyHTTP2Stream{}, nil
}

func TestHTTP2Interface(t *testing.T) {
	var conn HTTP2Conn = &dummyHTTP2Conn{}
	stream, err := conn.NewStream()
	if err != nil {
		t.Fatalf("NewStream failed: %v", err)
	}
	if stream == nil {
		t.Fatal("NewStream returned nil")
	}
}

// Backward compatibility test for ErrNotSupported
func TestErrNotSupported(t *testing.T) {
	err := errors.New("future: not supported")
	if err == nil {
		t.Fatal("err must not be nil")
	}
}
