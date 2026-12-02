package transport_test

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	gotls "crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"fmt"
	"io"
	"math/big"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/fabric/fabric-runtime/pkg/runtime/transport"
	"github.com/fabric/fabric-runtime/pkg/runtime/transport/http11"
	fabricsocks5 "github.com/fabric/fabric-runtime/pkg/runtime/transport/socks5"
	fabricTCP "github.com/fabric/fabric-runtime/pkg/runtime/transport/tcp"
	fabricTLS "github.com/fabric/fabric-runtime/pkg/runtime/transport/tls"
	"github.com/fabric/fabric-runtime/pkg/runtime/transport/udp"
	"github.com/fabric/fabric-runtime/pkg/runtime/transport/uds"
)

func TestTCPEcho(t *testing.T) {
	tr := fabricTCP.New()
	ctx := context.Background()

	ln, err := tr.Listen(ctx, "127.0.0.1:0")
	if err != nil {
		t.Fatalf("Listen failed: %v", err)
	}
	defer ln.Close()

	addr := ln.Addr().String()

	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		conn, err := ln.Accept(ctx)
		if err != nil {
			t.Errorf("Accept failed: %v", err)
			return
		}
		defer conn.Close()
		buf := make([]byte, 1024)
		n, err := conn.Read(buf)
		if err != nil {
			t.Errorf("Read failed: %v", err)
			return
		}
		conn.Write(buf[:n])
	}()

	conn, err := tr.Dial(ctx, addr)
	if err != nil {
		t.Fatalf("Dial failed: %v", err)
	}
	defer conn.Close()

	msg := []byte("hello tcp")
	if _, err := conn.Write(msg); err != nil {
		t.Fatalf("Write failed: %v", err)
	}

	buf := make([]byte, 1024)
	n, err := conn.Read(buf)
	if err != nil {
		t.Fatalf("Read failed: %v", err)
	}
	if string(buf[:n]) != string(msg) {
		t.Errorf("Expected %q, got %q", string(msg), string(buf[:n]))
	}

	wg.Wait()
}

func TestUDPEcho(t *testing.T) {
	tr := udp.New()
	ctx := context.Background()

	ln, err := tr.Listen(ctx, "127.0.0.1:0")
	if err != nil {
		t.Fatalf("Listen failed: %v", err)
	}
	defer ln.Close()

	addr := ln.Addr().String()

	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		conn, err := ln.Accept(ctx)
		if err != nil {
			t.Errorf("Accept failed: %v", err)
			return
		}
		defer conn.Close()
		buf := make([]byte, 1024)
		n, err := conn.Read(buf)
		if err != nil {
			t.Errorf("Read failed: %v", err)
			return
		}
		if _, err := conn.Write(buf[:n]); err != nil {
			t.Errorf("Write failed: %v", err)
		}
	}()

	time.Sleep(50 * time.Millisecond)

	conn, err := tr.Dial(ctx, addr)
	if err != nil {
		t.Fatalf("Dial failed: %v", err)
	}
	defer conn.Close()

	msg := []byte("hello udp")
	if _, err := conn.Write(msg); err != nil {
		t.Fatalf("Write failed: %v", err)
	}

	buf := make([]byte, 1024)
	n, err := conn.Read(buf)
	if err != nil {
		t.Fatalf("Read failed: %v", err)
	}
	if string(buf[:n]) != string(msg) {
		t.Errorf("Expected %q, got %q", string(msg), string(buf[:n]))
	}
	wg.Wait()
}

func TestTLSEcho(t *testing.T) {
	cert, err := generateTestCert()
	if err != nil {
		t.Fatalf("generate cert: %v", err)
	}

	serverTLSCfg := &gotls.Config{
		Certificates: []gotls.Certificate{cert},
		MinVersion:   gotls.VersionTLS12,
	}

	ctx := context.Background()

	serverTr, err := fabricTLS.New(fabricTLS.WithConfig(serverTLSCfg))
	if err != nil {
		t.Fatalf("New TLS server transport: %v", err)
	}

	ln, err := serverTr.Listen(ctx, "127.0.0.1:0")
	if err != nil {
		t.Fatalf("TLS Listen failed: %v", err)
	}
	defer ln.Close()

	addr := ln.Addr().String()

	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		conn, err := ln.Accept(ctx)
		if err != nil {
			t.Errorf("Accept failed: %v", err)
			return
		}
		defer conn.Close()
		buf := make([]byte, 1024)
		n, err := conn.Read(buf)
		if err != nil {
			t.Errorf("Read failed: %v", err)
			return
		}
		conn.Write(buf[:n])
	}()

	time.Sleep(50 * time.Millisecond)

	clientTLSCfg := &gotls.Config{
		InsecureSkipVerify: true,
		MinVersion:         gotls.VersionTLS12,
	}
	clientTr, err := fabricTLS.New(fabricTLS.WithConfig(clientTLSCfg))
	if err != nil {
		t.Fatalf("New TLS client: %v", err)
	}

	conn, err := clientTr.Dial(ctx, addr)
	if err != nil {
		t.Fatalf("TLS Dial failed: %v", err)
	}
	defer conn.Close()

	msg := []byte("hello tls")
	if _, err := conn.Write(msg); err != nil {
		t.Fatalf("Write failed: %v", err)
	}

	buf := make([]byte, 1024)
	n, err := conn.Read(buf)
	if err != nil {
		t.Fatalf("Read failed: %v", err)
	}
	if string(buf[:n]) != string(msg) {
		t.Errorf("Expected %q, got %q", string(msg), string(buf[:n]))
	}
	wg.Wait()
}

func TestUDSEcho(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping UDS test in short mode")
	}
	path := fmt.Sprintf("/tmp/fabric-test-%d.sock", time.Now().UnixNano())
	tr := uds.New()
	ctx := context.Background()

	ln, err := tr.Listen(ctx, path)
	if err != nil {
		t.Skipf("UDS not supported: %v", err)
	}
	defer ln.Close()

	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		conn, err := ln.Accept(ctx)
		if err != nil {
			t.Errorf("Accept failed: %v", err)
			return
		}
		defer conn.Close()
		buf := make([]byte, 1024)
		n, err := conn.Read(buf)
		if err != nil {
			t.Errorf("Read failed: %v", err)
			return
		}
		conn.Write(buf[:n])
	}()

	time.Sleep(50 * time.Millisecond)

	conn, err := tr.Dial(ctx, path)
	if err != nil {
		t.Fatalf("Dial failed: %v", err)
	}
	defer conn.Close()

	msg := []byte("hello uds")
	if _, err := conn.Write(msg); err != nil {
		t.Fatalf("Write failed: %v", err)
	}

	buf := make([]byte, 1024)
	n, err := conn.Read(buf)
	if err != nil {
		t.Fatalf("Read failed: %v", err)
	}
	if string(buf[:n]) != string(msg) {
		t.Errorf("Expected %q, got %q", string(msg), string(buf[:n]))
	}
	wg.Wait()
}

func TestRegistry(t *testing.T) {
	reg := transport.NewRegistry()
	tcpTr := fabricTCP.New()

	if err := reg.Register(tcpTr, 10); err != nil {
		t.Fatalf("Register failed: %v", err)
	}

	if err := reg.Register(tcpTr, 10); err == nil {
		t.Error("Expected error on duplicate registration")
	}

	got, ok := reg.Lookup("tcp")
	if !ok {
		t.Fatal("Lookup failed")
	}
	if got.Info().Name != "tcp" {
		t.Errorf("Expected 'tcp', got %q", got.Info().Name)
	}

	infos := reg.List()
	if len(infos) != 1 {
		t.Errorf("Expected 1 transport, got %d", len(infos))
	}

	selected, err := reg.SelectByCapability(transport.TransportCapabilities{
		Reliable: true,
		Ordered:  true,
	})
	if err != nil {
		t.Fatalf("SelectByCapability failed: %v", err)
	}
	if selected.Info().Name != "tcp" {
		t.Errorf("Expected 'tcp', got %q", selected.Info().Name)
	}

	if err := reg.Unregister("tcp"); err != nil {
		t.Fatalf("Unregister failed: %v", err)
	}
	if _, ok := reg.Lookup("tcp"); ok {
		t.Error("Expected lookup to fail after unregister")
	}
}

func TestManager(t *testing.T) {
	reg := transport.NewRegistry()
	mgr := transport.NewManager(reg)

	tcpTr := fabricTCP.New()
	if err := mgr.Register(tcpTr, 10); err != nil {
		t.Fatalf("Register failed: %v", err)
	}

	health := mgr.Health(context.Background())
	if h, ok := health["tcp"]; !ok {
		t.Error("Expected TCP health")
	} else if !h.Alive {
		t.Error("Expected TCP transport to be alive")
	}

	mgr.Shutdown()
}

func TestHTTPTransport(t *testing.T) {
	tr := http11.New()
	ctx := context.Background()

	ln, err := tr.Listen(ctx, "127.0.0.1:0")
	if err != nil {
		t.Fatalf("Listen failed: %v", err)
	}
	defer ln.Close()

	addr := ln.Addr().String()

	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		conn, err := ln.Accept(ctx)
		if err != nil {
			t.Errorf("Accept failed: %v", err)
			return
		}
		defer conn.Close()
		buf := make([]byte, 1024)
		n, err := conn.Read(buf)
		if err != nil {
			t.Errorf("Read failed: %v", err)
			return
		}
		conn.Write(buf[:n])
	}()

	time.Sleep(50 * time.Millisecond)

	conn, err := tr.Dial(ctx, addr)
	if err != nil {
		t.Fatalf("Dial failed: %v", err)
	}
	defer conn.Close()

	msg := []byte("hello http")
	if _, err := conn.Write(msg); err != nil {
		t.Fatalf("Write failed: %v", err)
	}

	buf := make([]byte, 1024)
	n, err := conn.Read(buf)
	if err != nil {
		t.Fatalf("Read failed: %v", err)
	}
	if n == 0 {
		t.Fatal("Read returned 0 bytes")
	}
	wg.Wait()
}

func TestTransportInfo(t *testing.T) {
	cases := []struct {
		name string
		tr   transport.Transport
	}{
		{"tcp", fabricTCP.New()},
		{"udp", udp.New()},
		{"http", http11.New()},
		{"uds", uds.New()},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			info := c.tr.Info()
			if info.Name == "" {
				t.Error("Name should not be empty")
			}
			if info.Version == "" {
				t.Error("Version should not be empty")
			}
			caps := c.tr.Capabilities()
			_ = caps
		})
	}
}

func TestSOCKS5Echo(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping SOCKS5 test in short mode")
	}

	// Start echo TCP server
	echoLn, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("Echo listen: %v", err)
	}
	defer echoLn.Close()
	echoAddr := echoLn.Addr().String()

	go func() {
		for {
			conn, err := echoLn.Accept()
			if err != nil {
				return
			}
			go func() {
				defer conn.Close()
				buf := make([]byte, 1024)
				n, _ := conn.Read(buf)
				conn.Write(buf[:n])
			}()
		}
	}()

	// Start SOCKS5 server
	socksLn, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("SOCKS5 listen: %v", err)
	}
	defer socksLn.Close()
	socksAddr := socksLn.Addr().String()

	go func() {
		for {
			conn, err := socksLn.Accept()
			if err != nil {
				return
			}
			go handleSOCKS5Connect(conn, echoAddr)
		}
	}()

	time.Sleep(100 * time.Millisecond)

	// Client: connect through SOCKS5 proxy
	client := fabricsocks5.NewClient(socksAddr)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	conn, err := client.Connect(ctx, echoAddr)
	if err != nil {
		t.Fatalf("SOCKS5 Connect failed: %v", err)
	}
	defer conn.Close()

	msg := []byte("hello socks5")
	if _, err := conn.Write(msg); err != nil {
		t.Fatalf("Write failed: %v", err)
	}
	buf := make([]byte, 1024)
	n, err := conn.Read(buf)
	if err != nil {
		t.Fatalf("Read failed: %v", err)
	}
	if string(buf[:n]) != string(msg) {
		t.Errorf("Expected %q, got %q", string(msg), string(buf[:n]))
	}
}

// handleSOCKS5Connect is a minimal SOCKS5 server handling CONNECT.
func handleSOCKS5Connect(conn net.Conn, targetAddr string) {
	defer conn.Close()

	// Version + methods
	buf := make([]byte, 2)
	if _, err := conn.Read(buf); err != nil {
		return
	}
	nmethods := int(buf[1])
	methods := make([]byte, nmethods)
	if _, err := conn.Read(methods); err != nil {
		return
	}
	// Reply: no auth
	conn.Write([]byte{5, 0})

	// Request
	hdr := make([]byte, 4)
	if _, err := conn.Read(hdr); err != nil {
		return
	}
	if hdr[1] != 1 { // not CONNECT
		conn.Write([]byte{5, 7, 0, 1, 0, 0, 0, 0, 0, 0})
		return
	}
	host, port, err := parseSOCKS5Addr(conn, hdr[3])
	if err != nil {
		return
	}
	_ = host
	_ = port

	// Connect to target
	target, err := net.Dial("tcp", targetAddr)
	if err != nil {
		conn.Write([]byte{5, 4, 0, 1, 0, 0, 0, 0, 0, 0}) // host unreachable
		return
	}
	defer target.Close()

	// Success reply
	localAddr := target.LocalAddr().(*net.TCPAddr)
	reply := buildSOCKS5Reply(0, localAddr)
	conn.Write(reply)

	// Bidirectional copy
	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		io.Copy(target, conn)
	}()
	go func() {
		defer wg.Done()
		io.Copy(conn, target)
	}()
	wg.Wait()
}

func parseSOCKS5Addr(conn net.Conn, atyp byte) (string, int, error) {
	var host string
	var port int

	switch atyp {
	case 1: // IPv4
		buf := make([]byte, 4)
		if _, err := conn.Read(buf); err != nil {
			return "", 0, err
		}
		host = net.IP(buf).String()
	case 3: // Domain
		buf := make([]byte, 1)
		if _, err := conn.Read(buf); err != nil {
			return "", 0, err
		}
		domain := make([]byte, buf[0])
		if _, err := conn.Read(domain); err != nil {
			return "", 0, err
		}
		host = string(domain)
	case 4: // IPv6
		buf := make([]byte, 16)
		if _, err := conn.Read(buf); err != nil {
			return "", 0, err
		}
		host = net.IP(buf).String()
	}

	portBuf := make([]byte, 2)
	if _, err := conn.Read(portBuf); err != nil {
		return "", 0, err
	}
	port = int(portBuf[0])<<8 | int(portBuf[1])
	return host, port, nil
}

func buildSOCKS5Reply(code byte, addr *net.TCPAddr) []byte {
	var atyp byte
	var ip net.IP
	if addr != nil {
		ip = addr.IP
		if ip4 := ip.To4(); ip4 != nil {
			atyp = 1
			ip = ip4
		} else {
			atyp = 4
			ip = ip.To16()
		}
	} else {
		atyp = 1
		ip = net.IPv4(0, 0, 0, 0)
	}
	port := 0
	if addr != nil {
		port = addr.Port
	}
	reply := []byte{5, code, 0, atyp}
	reply = append(reply, ip...)
	reply = append(reply, byte(port>>8), byte(port))
	return reply
}

// generateTestCert creates a self-signed TLS certificate for testing.
func generateTestCert() (gotls.Certificate, error) {
	priv, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return gotls.Certificate{}, fmt.Errorf("generate key: %w", err)
	}

	template := x509.Certificate{
		SerialNumber: big.NewInt(1),
		Subject: pkix.Name{
			CommonName: "fabric-test",
		},
		NotBefore:             time.Now(),
		NotAfter:              time.Now().Add(24 * time.Hour),
		KeyUsage:              x509.KeyUsageKeyEncipherment | x509.KeyUsageDigitalSignature,
		ExtKeyUsage:           []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth},
		BasicConstraintsValid: true,
		IPAddresses:           []net.IP{net.ParseIP("127.0.0.1")},
	}

	certDER, err := x509.CreateCertificate(rand.Reader, &template, &template, &priv.PublicKey, priv)
	if err != nil {
		return gotls.Certificate{}, fmt.Errorf("create cert: %w", err)
	}
	return gotls.Certificate{
		Certificate: [][]byte{certDER},
		PrivateKey:  priv,
	}, nil
}
