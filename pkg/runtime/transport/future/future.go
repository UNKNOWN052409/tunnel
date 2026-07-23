// Package future defines interface abstractions for transport protocols that
// require external dependencies or are deferred to future implementation phases.
//
// Current status: STUB INTERFACES ONLY — no real implementation is provided.
// Protocols covered: QUIC (quic-go), HTTP/3, WebSocket, HTTP/2.
//
// These interfaces allow higher layers to code against stable abstractions before
// the underlying transport implementations exist. Real implementations will require
// external dependencies (e.g., quic-go, nhooyr.io/websocket) and are planned for
// future phases.
//
// These interfaces intentionally do NOT embed transport.Transport because
// their Dial/Listen methods have different signatures (returning QUICConn
// instead of Conn). Future implementations will satisfy both transport.Transport
// and these extended interfaces via type assertion.
package future

import (
	"context"
	"net"
	"time"
)

// QUICConn defines the expected interface for QUIC connections.
// Real implementation requires quic-go or similar external dependency.
type QUICConn interface {
	Read(p []byte) (int, error)
	Write(p []byte) (int, error)
	Close() error
	LocalAddr() net.Addr
	RemoteAddr() net.Addr
	SetReadDeadline(t time.Time) error
	SetWriteDeadline(t time.Time) error
	Flush() error
	OpenStream() (QUICStream, error)
	AcceptStream(ctx context.Context) (QUICStream, error)
}

// QUICStream is a bidirectional stream within a QUIC connection.
type QUICStream interface {
	Read(p []byte) (int, error)
	Write(p []byte) (int, error)
	Close() error
	SetReadDeadline(t time.Time) error
	SetWriteDeadline(t time.Time) error
}

// QUICListener accepts inbound QUIC connections.
type QUICListener interface {
	Accept(ctx context.Context) (QUICConn, error)
	Close() error
	Addr() net.Addr
}

// HTTP3Conn is an HTTP/3 connection.
type HTTP3Conn interface {
	Read(p []byte) (int, error)
	Write(p []byte) (int, error)
	Close() error
	LocalAddr() net.Addr
	RemoteAddr() net.Addr
	SetReadDeadline(t time.Time) error
	SetWriteDeadline(t time.Time) error
	Flush() error
	OpenStream() (QUICStream, error)
	AcceptStream(ctx context.Context) (QUICStream, error)
}

// WebSocketConn is a WebSocket connection wrapping transport.Conn.
type WebSocketConn interface {
	Read(p []byte) (int, error)
	Write(p []byte) (int, error)
	Close() error
	LocalAddr() net.Addr
	RemoteAddr() net.Addr
	SetReadDeadline(t time.Time) error
	SetWriteDeadline(t time.Time) error
	Flush() error
	ReadMessage() ([]byte, error)
	WriteMessage(data []byte) error
}

// HTTP2Conn represents an HTTP/2 connection (multiplexed streams over TLS).
type HTTP2Conn interface {
	Read(p []byte) (int, error)
	Write(p []byte) (int, error)
	Close() error
	LocalAddr() net.Addr
	RemoteAddr() net.Addr
	SetReadDeadline(t time.Time) error
	SetWriteDeadline(t time.Time) error
	Flush() error
	NewStream() (HTTP2Stream, error)
	AcceptStream(ctx context.Context) (HTTP2Stream, error)
}

// HTTP2Stream is a single HTTP/2 stream within a connection.
type HTTP2Stream interface {
	Read(p []byte) (int, error)
	Write(p []byte) (int, error)
	Close() error
	SetReadDeadline(t time.Time) error
	SetWriteDeadline(t time.Time) error
}
