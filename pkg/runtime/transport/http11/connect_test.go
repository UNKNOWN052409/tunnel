package http11

import (
	"bufio"
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/fabric/fabric-runtime/pkg/runtime/transport"
)

const localTestTimeout = 5 * time.Second

// Each server accepts one connection. Cleanup closes both the listener and any
// accepted socket even when a client assertion fails during the handshake.
func startLocalTCP(t *testing.T, handle func(net.Conn) error) (string, <-chan error) {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	var mu sync.Mutex
	var active net.Conn
	closed := false
	t.Cleanup(func() {
		mu.Lock()
		closed = true
		conn := active
		mu.Unlock()
		ln.Close()
		if conn != nil {
			conn.Close()
		}
	})
	done := make(chan error, 1)
	go func() {
		conn, err := ln.Accept()
		if err != nil {
			done <- err
			return
		}
		defer conn.Close()
		mu.Lock()
		active = conn
		stopped := closed
		mu.Unlock()
		if stopped {
			done <- net.ErrClosed
			return
		}
		if err := conn.SetDeadline(time.Now().Add(localTestTimeout)); err != nil {
			done <- err
			return
		}
		done <- handle(conn)
	}()
	return ln.Addr().String(), done
}

func startLocalProxy(t *testing.T, handle func(net.Conn, *bufio.Reader, *http.Request) error) (string, <-chan error) {
	t.Helper()
	return startLocalTCP(t, func(conn net.Conn) error {
		reader := bufio.NewReader(conn)
		req, err := http.ReadRequest(reader)
		if err != nil {
			return fmt.Errorf("read proxy request: %w", err)
		}
		if req.Method != http.MethodConnect {
			return fmt.Errorf("method = %q, want CONNECT", req.Method)
		}
		return handle(conn, reader, req)
	})
}

func awaitLocalServer(t *testing.T, done <-chan error) {
	t.Helper()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("local server: %v", err)
		}
	case <-time.After(localTestTimeout):
		t.Fatal("local server did not finish")
	}
}

func requirePeerClosed(conn net.Conn) error {
	_, err := io.Copy(io.Discard, conn)
	var netErr net.Error
	if errors.As(err, &netErr) && netErr.Timeout() {
		return fmt.Errorf("waiting for client closure: %w", err)
	}
	// Closing with unread rejection bytes can produce a TCP reset instead of EOF.
	return nil
}

func TestCONNECTUsesAuthorityRequest(t *testing.T) {
	for _, target := range []string{"example.test:443", "192.0.2.1:8080", "[2001:db8::1]:8443"} {
		t.Run(target, func(t *testing.T) {
			addr, done := startLocalTCP(t, func(conn net.Conn) error {
				reader := bufio.NewReader(conn)
				var request strings.Builder
				for {
					line, err := reader.ReadString('\n')
					if err != nil {
						return err
					}
					request.WriteString(line)
					if line == "\r\n" {
						break
					}
				}
				want := "CONNECT " + target + " HTTP/1.1\r\nHost: " + target + "\r\n\r\n"
				if request.String() != want {
					return fmt.Errorf("request = %q, want %q", request.String(), want)
				}
				_, err := io.WriteString(conn, "HTTP/1.1 200 Connection Established\r\n\r\n")
				return err
			})
			tr := New(WithProxy("http://" + addr))
			defer tr.Close()
			ctx, cancel := context.WithTimeout(context.Background(), localTestTimeout)
			defer cancel()
			conn, err := tr.Dial(ctx, target)
			if err != nil {
				t.Fatal(err)
			}
			conn.Close()
			awaitLocalServer(t, done)
		})
	}
}

func TestCONNECTRejectsInvalidTargetsBeforeProxyDial(t *testing.T) {
	targets := []string{
		"example.test:443\r\nX-Injected: yes", "example.test\r\nHost: other:443",
		"example.test:443\n", "example.test\t:443", "example.test\x00:443",
		"http://example.test:443", "user@example.test:443", "example.test:443/path",
		"example.test:443?query", "example.test:443#fragment", "example.test\\other:443",
		"example%0d%0a.test:443", "example.test:0", "example.test:65536",
		"example.test:https", "example.test:+443", "example.test:", ":443", "example.test",
		"[example.test]:443", "[fe80::1%eth0]:443", "[::1]:443 trailing",
		strings.Repeat("a", maxConnectTargetBytes) + ":443",
	}
	// A closed local port keeps this test deterministic if validation regresses.
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := ln.Addr().String()
	ln.Close()
	tr := New(WithProxy("http://" + addr))
	defer tr.Close()
	for _, target := range targets {
		conn, err := tr.Dial(context.Background(), target)
		if conn != nil {
			conn.Close()
			t.Errorf("Dial(%q) returned a connection", target)
		}
		if err == nil || !strings.Contains(err.Error(), "invalid CONNECT target") {
			t.Errorf("Dial(%q) error = %v, want target validation error", target, err)
		}
	}
}

func TestProxyURLFailsClosed(t *testing.T) {
	addr, _ := startLocalTCP(t, func(conn net.Conn) error { return nil })
	for _, proxy := range []string{
		"http://%zz", "", "http:///missing-host", "socks5://127.0.0.1:1080",
		"ftp://127.0.0.1:21", "http://127.0.0.1:", "http://127.0.0.1:0",
		"http://user:secret@127.0.0.1:80", "http://127.0.0.1:80/path",
		"http://127.0.0.1:80?query", "http://127.0.0.1:80#fragment",
	} {
		t.Run(proxy, func(t *testing.T) {
			tr := New(WithProxy(proxy))
			defer tr.Close()
			ctx, cancel := context.WithTimeout(context.Background(), localTestTimeout)
			defer cancel()
			conn, err := tr.Dial(ctx, addr)
			if conn != nil {
				conn.Close()
				t.Error("invalid proxy configuration bypassed the proxy")
			}
			if err == nil || !strings.Contains(err.Error(), "proxy") {
				t.Errorf("invalid proxy URL error = %v", err)
			}
		})
	}
}

func TestProxyURLDefaultPorts(t *testing.T) {
	for _, test := range []struct {
		url  string
		want string
	}{
		{"http://example.test", "example.test:80"},
		{"https://example.test/", "example.test:443"},
		{"http://[::1]", "[::1]:80"},
		{"https://[::1]:8443", "[::1]:8443"},
	} {
		u, err := url.Parse(test.url)
		if err != nil {
			t.Fatal(err)
		}
		got, err := proxyAddress(u)
		if err != nil || got != test.want {
			t.Errorf("proxyAddress(%q) = %q, %v; want %q", test.url, got, err, test.want)
		}
	}
}

func TestCONNECTReadAheadAndFramingAreOpaque(t *testing.T) {
	payload := []byte{'\x00', '\xff', '\r', '\n', '0', '\r', '\n', '\r', '\n', 'x'}
	for _, status := range []int{200, 201, 204, 299} {
		t.Run(fmt.Sprint(status), func(t *testing.T) {
			addr, done := startLocalProxy(t, func(conn net.Conn, reader *bufio.Reader, req *http.Request) error {
				// Successful CONNECT ignores these HTTP framing fields. The bytes
				// following the header must survive without draining or decoding.
				header := fmt.Sprintf("HTTP/1.1 %d Tunnel\r\nContent-Length: invalid\r\nTransfer-Encoding: chunked\r\n\r\n", status)
				_, err := conn.Write(append([]byte(header), payload...))
				return err
			})
			tr := New(WithProxy("http://" + addr))
			defer tr.Close()
			ctx, cancel := context.WithTimeout(context.Background(), localTestTimeout)
			defer cancel()
			conn, err := tr.Dial(ctx, "example.test:443")
			if err != nil {
				t.Fatal(err)
			}
			defer conn.Close()
			if err := conn.SetReadDeadline(time.Now().Add(localTestTimeout)); err != nil {
				t.Fatal(err)
			}
			got, err := io.ReadAll(conn)
			if err != nil || !bytes.Equal(got, payload) {
				t.Fatalf("tunnel bytes = %x, %v; want %x", got, err, payload)
			}
			awaitLocalServer(t, done)
		})
	}
}

func TestCONNECTRetainsBufferedBytes(t *testing.T) {
	payload := []byte("\x00\x01first tunnel bytes\xff\r\n")
	reader := bufio.NewReader(bytes.NewReader(append([]byte("HTTP/1.1 200 OK\r\n\r\n"), payload...)))
	if err := readConnectResponse(reader); err != nil {
		t.Fatal(err)
	}
	if reader.Buffered() != len(payload) {
		t.Fatalf("read-ahead fixture buffered %d bytes, want %d", reader.Buffered(), len(payload))
	}
	conn := &streamConn{reader: reader}
	got, err := io.ReadAll(conn)
	if err != nil || !bytes.Equal(got, payload) {
		t.Fatalf("buffered tunnel = %x, %v; want %x", got, err, payload)
	}
}

func TestCONNECTConcurrentReadsPreserveBytes(t *testing.T) {
	payload := make([]byte, 128*1024)
	for i := range payload {
		payload[i] = byte(i)
	}
	addr, done := startLocalProxy(t, func(conn net.Conn, reader *bufio.Reader, req *http.Request) error {
		_, err := conn.Write(append([]byte("HTTP/1.1 200 OK\r\n\r\n"), payload...))
		return err
	})
	tr := New(WithProxy("http://" + addr))
	defer tr.Close()
	ctx, cancel := context.WithTimeout(context.Background(), localTestTimeout)
	defer cancel()
	conn, err := tr.Dial(ctx, "example.test:443")
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	if err := conn.SetReadDeadline(time.Now().Add(localTestTimeout)); err != nil {
		t.Fatal(err)
	}
	type result struct {
		counts [256]int
		err    error
	}
	start := make(chan struct{})
	results := make(chan result, 2)
	for i := 0; i < 2; i++ {
		go func() {
			<-start
			var r result
			buf := make([]byte, 37)
			for {
				n, err := conn.Read(buf)
				for _, b := range buf[:n] {
					r.counts[b]++
				}
				if err != nil {
					if err != io.EOF {
						r.err = err
					}
					results <- r
					return
				}
			}
		}()
	}
	close(start)
	var counts [256]int
	for i := 0; i < 2; i++ {
		r := <-results
		if r.err != nil {
			t.Fatal(r.err)
		}
		for b, n := range r.counts {
			counts[b] += n
		}
	}
	for b, count := range counts {
		if count != len(payload)/256 {
			t.Fatalf("byte %#x delivered %d times, want %d", b, count, len(payload)/256)
		}
	}
	awaitLocalServer(t, done)
}

func TestCONNECTInformationalResponses(t *testing.T) {
	addr, done := startLocalProxy(t, func(conn net.Conn, reader *bufio.Reader, req *http.Request) error {
		_, err := io.WriteString(conn, strings.Repeat("HTTP/1.1 103 Early Hints\r\nLink: </next>\r\n\r\n", maxConnectInterim)+"HTTP/1.0 200 OK\r\n\r\nnext-protocol")
		return err
	})
	tr := New(WithProxy("http://" + addr))
	defer tr.Close()
	ctx, cancel := context.WithTimeout(context.Background(), localTestTimeout)
	defer cancel()
	conn, err := tr.Dial(ctx, "example.test:443")
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	got, err := io.ReadAll(conn)
	if err != nil || string(got) != "next-protocol" {
		t.Fatalf("after informational responses = %q, %v", got, err)
	}
	awaitLocalServer(t, done)
}

func TestCONNECTRejectsInvalidResponsesWithoutDraining(t *testing.T) {
	for _, test := range []struct {
		name     string
		response string
		want     string
	}{
		{"auth", "HTTP/1.1 407 Proxy Authentication Required\r\nContent-Length: 1000000\r\n\r\nx", "status 407"},
		{"redirect", "HTTP/1.1 302 Found\r\nLocation: http://elsewhere.invalid/\r\n\r\n", "status 302"},
		{"server error", "HTTP/1.1 500 Error\r\nTransfer-Encoding: chunked\r\n\r\n", "status 500"},
		{"upgrade", "HTTP/1.1 101 Switching Protocols\r\n\r\n", "status 101"},
		{"bad status", "HTTP/1.1 two hundred\r\n\r\n", "status line"},
		{"short status", "HTTP/1.1 20 OK\r\n\r\n", "status line"},
		{"bad version", "HTTP/2.0 200 OK\r\n\r\n", "status line"},
		{"noncanonical version", "HTTP/1.01 200 OK\r\n\r\n", "status line"},
		{"bad status control", "HTTP/1.1 200 O\x00K\r\n\r\n", "status character"},
		{"bad header", "HTTP/1.1 200 OK\r\nBad Header: value\r\n\r\n", "headers"},
		{"header tab", "HTTP/1.1 200 OK\r\nBad\tHeader: value\r\n\r\n", "headers"},
		{"header separator", "HTTP/1.1 200 OK\r\nBad(Header): value\r\n\r\n", "headers"},
		{"folded header", "HTTP/1.1 200 OK\r\nX-Test: value\r\n continued\r\n\r\n", "headers"},
		{"header control", "HTTP/1.1 200 OK\r\nX-Test: va\x00lue\r\n\r\n", "headers"},
		{"empty header name", "HTTP/1.1 200 OK\r\n: value\r\n\r\n", "headers"},
		{"bare LF", "HTTP/1.1 200 OK\n\n", "CRLF"},
		{"large header", "HTTP/1.1 200 OK\r\nX-Large: " + strings.Repeat("x", maxConnectResponseBytes) + "\r\n\r\n", "too large"},
		{"unterminated header", "HTTP/1.1 200 OK\r\nX-Large: " + strings.Repeat("x", maxConnectResponseBytes), "too large"},
		{"large status", "HTTP/1.1 200 " + strings.Repeat("x", maxConnectResponseBytes), "too large"},
		{"too many interim", strings.Repeat("HTTP/1.1 100 Continue\r\n\r\n", maxConnectInterim+1), "too many"},
		{"shared header budget", "HTTP/1.1 103 Early Hints\r\nX-Large: " + strings.Repeat("x", maxConnectResponseBytes/2) + "\r\n\r\nHTTP/1.1 200 OK\r\nX-Large: " + strings.Repeat("x", maxConnectResponseBytes/2) + "\r\n\r\n", "too large"},
	} {
		t.Run(test.name, func(t *testing.T) {
			addr, done := startLocalProxy(t, func(conn net.Conn, reader *bufio.Reader, req *http.Request) error {
				// The connection remains open after the rejection header. Dial must
				// close it without waiting for the advertised or unbounded body.
				_, _ = io.WriteString(conn, test.response)
				return requirePeerClosed(conn)
			})
			tr := New(WithProxy("http://" + addr))
			defer tr.Close()
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			defer cancel()
			conn, err := tr.Dial(ctx, "example.test:443")
			if conn != nil {
				conn.Close()
				t.Fatal("invalid response returned a tunnel")
			}
			if err == nil || !strings.Contains(err.Error(), test.want) {
				t.Fatalf("Dial error = %v, want %q", err, test.want)
			}
			awaitLocalServer(t, done)
		})
	}
}

func TestCONNECTTruncatedResponse(t *testing.T) {
	addr, done := startLocalProxy(t, func(conn net.Conn, reader *bufio.Reader, req *http.Request) error {
		_, err := io.WriteString(conn, "HTTP/1.1 200 OK\r\nX-Incomplete: value")
		return err
	})
	tr := New(WithProxy("http://" + addr))
	defer tr.Close()
	conn, err := tr.Dial(context.Background(), "example.test:443")
	if conn != nil {
		conn.Close()
		t.Fatal("truncated response returned a tunnel")
	}
	if !errors.Is(err, io.EOF) {
		t.Fatalf("truncated response error = %v, want EOF", err)
	}
	awaitLocalServer(t, done)
}

func TestCONNECTCancellationClosesPendingSocket(t *testing.T) {
	for _, deadline := range []bool{false, true} {
		t.Run(fmt.Sprintf("deadline=%t", deadline), func(t *testing.T) {
			requested := make(chan struct{})
			addr, done := startLocalProxy(t, func(conn net.Conn, reader *bufio.Reader, req *http.Request) error {
				if _, err := io.WriteString(conn, "HTTP/1.1 200 OK\r\nX-Pending: value\r\n"); err != nil {
					return err
				}
				close(requested)
				return requirePeerClosed(conn)
			})
			tr := New(WithProxy("http://" + addr))
			defer tr.Close()
			ctx, cancel := context.WithCancel(context.Background())
			want := error(context.Canceled)
			if deadline {
				cancel()
				ctx, cancel = context.WithTimeout(context.Background(), time.Second)
				want = context.DeadlineExceeded
			}
			defer cancel()
			result := make(chan error, 1)
			go func() {
				conn, err := tr.Dial(ctx, "example.test:443")
				if conn != nil {
					conn.Close()
					result <- fmt.Errorf("pending CONNECT returned a tunnel")
					return
				}
				result <- err
			}()
			select {
			case <-requested:
			case <-time.After(localTestTimeout):
				t.Fatal("CONNECT was not received")
			}
			if !deadline {
				cancel()
			}
			select {
			case err := <-result:
				if !errors.Is(err, want) {
					t.Fatalf("canceled CONNECT error = %v, want %v", err, want)
				}
			case <-time.After(2 * time.Second):
				t.Fatal("CONNECT ignored context cancellation")
			}
			awaitLocalServer(t, done)
		})
	}
}

func TestProxyDialHonorsAlreadyCanceledContext(t *testing.T) {
	addr, _ := startLocalTCP(t, func(conn net.Conn) error { return nil })
	tr := New(WithProxy("http://" + addr))
	defer tr.Close()
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	conn, err := tr.Dial(ctx, "example.test:443")
	if conn != nil {
		conn.Close()
	}
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("Dial with canceled context = %v", err)
	}
}

func TestCONNECTContextEndsAtHandoff(t *testing.T) {
	payload := []byte("\x00\xffafter dial cancellation\r\n")
	addr, done := startLocalProxy(t, func(conn net.Conn, reader *bufio.Reader, req *http.Request) error {
		if _, err := io.WriteString(conn, "HTTP/1.1 200 OK\r\n\r\n"); err != nil {
			return err
		}
		got := make([]byte, len(payload))
		if _, err := io.ReadFull(reader, got); err != nil {
			return err
		}
		if !bytes.Equal(got, payload) {
			return fmt.Errorf("post-handoff upload = %x, want %x", got, payload)
		}
		_, err := conn.Write(got)
		return err
	})
	tr := New(WithProxy("http://" + addr))
	defer tr.Close()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	conn, err := tr.Dial(ctx, "example.test:443")
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	cancel()
	if err := conn.SetWriteDeadline(time.Now().Add(localTestTimeout)); err != nil {
		t.Fatal(err)
	}
	if _, err := conn.Write(payload); err != nil {
		t.Fatalf("write after handoff cancellation: %v", err)
	}
	if err := conn.Flush(); err != nil {
		t.Fatal(err)
	}
	if err := conn.SetReadDeadline(time.Now().Add(localTestTimeout)); err != nil {
		t.Fatal(err)
	}
	got, err := io.ReadAll(conn)
	if err != nil || !bytes.Equal(got, payload) {
		t.Fatalf("post-handoff echo = %x, %v; want %x", got, err, payload)
	}
	awaitLocalServer(t, done)
}

func TestCONNECTForwardsExactBytesAndHalfClose(t *testing.T) {
	upload := bytes.Repeat([]byte{0, 1, 2, '\r', '\n', 0xff, 0x80}, 32771)
	download := bytes.Repeat([]byte("reply\x00\xff\r\n"), 8195)
	target, targetDone := startLocalTCP(t, func(conn net.Conn) error {
		got, err := io.ReadAll(conn)
		if err != nil {
			return err
		}
		if !bytes.Equal(got, upload) {
			return fmt.Errorf("forwarded upload differs: got %d bytes, want %d", len(got), len(upload))
		}
		if _, err := conn.Write(download); err != nil {
			return err
		}
		return conn.(*net.TCPConn).CloseWrite()
	})
	proxy, proxyDone := startLocalProxy(t, func(client net.Conn, reader *bufio.Reader, req *http.Request) error {
		if req.Host != target || req.RequestURI != target {
			return fmt.Errorf("proxy target = %q/%q, want %q", req.Host, req.RequestURI, target)
		}
		upstream, err := net.DialTimeout("tcp", req.Host, localTestTimeout)
		if err != nil {
			return err
		}
		defer upstream.Close()
		if err := upstream.SetDeadline(time.Now().Add(localTestTimeout)); err != nil {
			return err
		}
		if _, err := io.WriteString(client, "HTTP/1.1 200 Connection Established\r\n\r\n"); err != nil {
			return err
		}
		uploadDone := make(chan error, 1)
		go func() {
			_, err := io.Copy(upstream, reader)
			if err == nil {
				err = upstream.(*net.TCPConn).CloseWrite()
			}
			uploadDone <- err
		}()
		_, readErr := io.Copy(client, upstream)
		if readErr == nil {
			readErr = client.(*net.TCPConn).CloseWrite()
		}
		return errors.Join(readErr, <-uploadDone)
	})
	tr := New(WithProxy("http://" + proxy))
	defer tr.Close()
	ctx, cancel := context.WithTimeout(context.Background(), localTestTimeout)
	defer cancel()
	conn, err := tr.Dial(ctx, target)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	if err := conn.SetWriteDeadline(time.Now().Add(localTestTimeout)); err != nil {
		t.Fatal(err)
	}
	if _, err := io.Copy(conn, bytes.NewReader(upload)); err != nil {
		t.Fatal(err)
	}
	half, ok := conn.(interface{ CloseWrite() error })
	if !ok {
		t.Fatal("CONNECT connection hides write-half-close")
	}
	if err := half.CloseWrite(); err != nil {
		t.Fatal(err)
	}
	if err := conn.SetReadDeadline(time.Now().Add(localTestTimeout)); err != nil {
		t.Fatal(err)
	}
	got, err := io.ReadAll(conn)
	if err != nil || !bytes.Equal(got, download) {
		t.Fatalf("forwarded reply differs: got %d bytes, %v; want %d", len(got), err, len(download))
	}
	awaitLocalServer(t, targetDone)
	awaitLocalServer(t, proxyDone)
}

func newTLSConnectProxy(t *testing.T, payload []byte) *httptest.Server {
	t.Helper()
	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		if req.Method != http.MethodConnect || req.Host != "example.test:443" {
			http.Error(w, "CONNECT required", http.StatusBadRequest)
			return
		}
		conn, rw, err := w.(http.Hijacker).Hijack()
		if err != nil {
			return
		}
		defer conn.Close()
		conn.SetDeadline(time.Now().Add(localTestTimeout))
		if _, err := rw.WriteString("HTTP/1.1 200 OK\r\n\r\n"); err != nil {
			return
		}
		if _, err := rw.Write(payload); err != nil {
			return
		}
		rw.Flush()
	}))
	srv.Config.ErrorLog = log.New(io.Discard, "", 0)
	srv.TLS = &tls.Config{MinVersion: tls.VersionTLS12, NextProtos: []string{"http/1.1"}}
	srv.StartTLS()
	t.Cleanup(srv.Close)
	return srv
}

func TestHTTPSProxyVerifiesTLSWithProvidedConfiguration(t *testing.T) {
	payload := []byte("verified TLS proxy\x00\xff\r\n")
	srv := newTLSConnectProxy(t, payload)
	roots := x509.NewCertPool()
	roots.AddCert(srv.Certificate())
	cfg := &tls.Config{RootCAs: roots, MinVersion: tls.VersionTLS12, NextProtos: []string{"h2", "http/1.1"}}
	tr := New(WithProxy(srv.URL), WithTLSConfig(cfg))
	defer tr.Close()
	// New must snapshot configuration instead of observing later field changes.
	cfg.ServerName = "changed-after-new.invalid"
	ctx, cancel := context.WithTimeout(context.Background(), localTestTimeout)
	defer cancel()
	conn, err := tr.Dial(ctx, "example.test:443")
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	if err := conn.SetReadDeadline(time.Now().Add(localTestTimeout)); err != nil {
		t.Fatal(err)
	}
	got, err := io.ReadAll(conn)
	if err != nil || !bytes.Equal(got, payload) {
		t.Fatalf("TLS tunnel bytes = %x, %v; want %x", got, err, payload)
	}
	if cfg.ServerName != "changed-after-new.invalid" || strings.Join(cfg.NextProtos, ",") != "h2,http/1.1" {
		t.Errorf("Dial mutated caller TLS configuration: %+v", cfg)
	}
	if tr.tlsConfig.ServerName != "" || strings.Join(tr.tlsConfig.NextProtos, ",") != "h2,http/1.1" {
		t.Error("Dial mutated transport TLS configuration")
	}
	if tr.Info().Security != transport.SecurityNone || tr.Capabilities().Encryption {
		t.Error("proxy-hop TLS must not claim encryption for raw HTTP endpoints/listeners")
	}
}

func TestHTTPSProxyRejectsUntrustedOrMismatchedCertificates(t *testing.T) {
	srv := newTLSConnectProxy(t, []byte("must not arrive"))
	roots := x509.NewCertPool()
	roots.AddCert(srv.Certificate())
	for _, test := range []struct {
		name string
		cfg  *tls.Config
	}{
		{"untrusted default", nil},
		{"hostname mismatch", &tls.Config{RootCAs: roots, ServerName: "wrong.invalid", MinVersion: tls.VersionTLS12}},
	} {
		t.Run(test.name, func(t *testing.T) {
			tr := New(WithProxy(srv.URL), WithTLSConfig(test.cfg))
			defer tr.Close()
			ctx, cancel := context.WithTimeout(context.Background(), localTestTimeout)
			defer cancel()
			conn, err := tr.Dial(ctx, "example.test:443")
			if conn != nil {
				conn.Close()
				t.Fatal("unverified HTTPS proxy returned a tunnel")
			}
			var verifyErr *tls.CertificateVerificationError
			if !errors.As(err, &verifyErr) {
				t.Fatalf("TLS verification error = %v", err)
			}
		})
	}
}

func TestHTTPSProxyRejectsDisabledVerification(t *testing.T) {
	srv := newTLSConnectProxy(t, nil)
	tr := New(WithProxy(srv.URL), WithTLSConfig(&tls.Config{InsecureSkipVerify: true}))
	defer tr.Close()
	ctx, cancel := context.WithTimeout(context.Background(), localTestTimeout)
	defer cancel()
	conn, err := tr.Dial(ctx, "example.test:443")
	if conn != nil {
		conn.Close()
	}
	if err == nil || !strings.Contains(err.Error(), "requires certificate verification") {
		t.Fatalf("disabled TLS verification error = %v", err)
	}
}

func TestHTTPSProxyHandshakeCancellation(t *testing.T) {
	started := make(chan struct{})
	addr, done := startLocalTCP(t, func(conn net.Conn) error {
		// Read the first TLS bytes without sending a ServerHello.
		var first [1]byte
		if _, err := io.ReadFull(conn, first[:]); err != nil {
			return err
		}
		if first[0] != 0x16 {
			return fmt.Errorf("first HTTPS proxy byte = %#x, want TLS handshake", first[0])
		}
		close(started)
		return requirePeerClosed(conn)
	})
	tr := New(WithProxy("https://" + addr))
	defer tr.Close()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	result := make(chan error, 1)
	go func() {
		conn, err := tr.Dial(ctx, "example.test:443")
		if conn != nil {
			conn.Close()
			result <- fmt.Errorf("stalled TLS handshake returned a tunnel")
			return
		}
		result <- err
	}()
	select {
	case <-started:
	case <-time.After(localTestTimeout):
		t.Fatal("HTTPS proxy did not receive a TLS handshake")
	}
	cancel()
	select {
	case err := <-result:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("TLS handshake cancellation = %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("TLS handshake ignored cancellation")
	}
	awaitLocalServer(t, done)
}

func TestHTTPHealthDoesNotClaimUnprobedProxy(t *testing.T) {
	tr := New(WithProxy("https://127.0.0.1:1"))
	defer tr.Close()
	health := tr.Health(context.Background())
	if health.Alive || health.Error == "" || health.Latency != 0 {
		t.Fatalf("unprobed proxy health = %+v", health)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	health = tr.Health(ctx)
	if health.Alive || health.Error != context.Canceled.Error() {
		t.Fatalf("canceled health = %+v", health)
	}
}
