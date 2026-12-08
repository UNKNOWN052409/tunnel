package http11

import (
	"bufio"
	"net"
	"sync"

	"github.com/fabric/fabric-runtime/pkg/runtime/transport"
)

// streamConn retains CONNECT read-ahead and the underlying connection's optional
// half-close operations. Embedding net.Conn also preserves address and deadline
// semantics without bypassing the buffered reader during io.Copy.
type streamConn struct {
	net.Conn
	reader *bufio.Reader
	readMu sync.Mutex
}

func (c *streamConn) Read(p []byte) (int, error) {
	if c.reader != nil {
		c.readMu.Lock()
		defer c.readMu.Unlock()
		return c.reader.Read(p)
	}
	return c.Conn.Read(p)
}

func (c *streamConn) Flush() error { return nil }

func (c *streamConn) CloseWrite() error {
	if conn, ok := c.Conn.(interface{ CloseWrite() error }); ok {
		return conn.CloseWrite()
	}
	return transport.ErrUnsupportedCapability
}

func (c *streamConn) CloseRead() error {
	if conn, ok := c.Conn.(interface{ CloseRead() error }); ok {
		return conn.CloseRead()
	}
	return transport.ErrUnsupportedCapability
}

var _ transport.Conn = (*streamConn)(nil)
