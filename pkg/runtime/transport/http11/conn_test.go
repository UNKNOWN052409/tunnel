package http11

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"testing"
	"time"

	"github.com/fabric/fabric-runtime/pkg/runtime/transport"
)

func TestDirectHTTPStreamSupportsHalfCloseAndExactReply(t *testing.T) {
	tr := New()
	defer tr.Close()
	ctx, cancel := context.WithTimeout(context.Background(), localTestTimeout)
	defer cancel()
	ln, err := tr.Listen(ctx, "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	upload := bytes.Repeat([]byte{0, 0xff, 0x80, '\r', '\n', 1}, 10007)
	reply := bytes.Repeat([]byte("after EOF\x00\xff"), 7001)
	done := make(chan error, 1)
	go func() {
		conn, err := ln.Accept(ctx)
		if err != nil {
			done <- err
			return
		}
		defer conn.Close()
		if err := conn.SetReadDeadline(time.Now().Add(localTestTimeout)); err != nil {
			done <- err
			return
		}
		got, err := io.ReadAll(conn)
		if err != nil || !bytes.Equal(got, upload) {
			done <- fmt.Errorf("direct upload differs: got %d bytes, %v; want %d", len(got), err, len(upload))
			return
		}
		if err := conn.SetWriteDeadline(time.Now().Add(localTestTimeout)); err != nil {
			done <- err
			return
		}
		if _, err := conn.Write(reply); err != nil {
			done <- err
			return
		}
		half, ok := conn.(interface{ CloseWrite() error })
		if !ok {
			done <- errors.New("accepted HTTP stream hides write-half-close")
			return
		}
		done <- half.CloseWrite()
	}()
	conn, err := tr.Dial(ctx, ln.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	if conn.LocalAddr() == nil || conn.RemoteAddr().String() != ln.Addr().String() {
		t.Errorf("connection addresses = %v / %v", conn.LocalAddr(), conn.RemoteAddr())
	}
	if err := conn.SetWriteDeadline(time.Now().Add(localTestTimeout)); err != nil {
		t.Fatal(err)
	}
	if _, err := conn.Write(upload); err != nil {
		t.Fatal(err)
	}
	half, ok := conn.(interface{ CloseWrite() error })
	if !ok {
		t.Fatal("direct HTTP stream hides write-half-close")
	}
	if err := half.CloseWrite(); err != nil {
		t.Fatal(err)
	}
	if err := conn.SetReadDeadline(time.Now().Add(localTestTimeout)); err != nil {
		t.Fatal(err)
	}
	got, err := io.ReadAll(conn)
	if err != nil || !bytes.Equal(got, reply) {
		t.Fatalf("direct reply differs: got %d bytes, %v; want %d", len(got), err, len(reply))
	}
	awaitLocalServer(t, done)
}

func TestStreamConnUnsupportedHalfClose(t *testing.T) {
	client, server := net.Pipe()
	defer client.Close()
	defer server.Close()
	conn := &streamConn{Conn: client}
	if err := conn.CloseWrite(); !errors.Is(err, transport.ErrUnsupportedCapability) {
		t.Errorf("CloseWrite = %v, want unsupported", err)
	}
	if err := conn.CloseRead(); !errors.Is(err, transport.ErrUnsupportedCapability) {
		t.Errorf("CloseRead = %v, want unsupported", err)
	}
}

func TestCanceledHTTPDialAndListen(t *testing.T) {
	tr := New()
	defer tr.Close()
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	conn, err := tr.Dial(ctx, "127.0.0.1:1")
	if conn != nil {
		conn.Close()
	}
	if !errors.Is(err, context.Canceled) {
		t.Errorf("canceled Dial = %v", err)
	}
	ln, err := tr.Listen(ctx, "127.0.0.1:0")
	if ln != nil {
		ln.Close()
	}
	if !errors.Is(err, context.Canceled) {
		t.Errorf("canceled Listen = %v", err)
	}
}
