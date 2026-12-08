package tls

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"errors"
	"fmt"
	"io"
	"math/big"
	"net"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/fabric/fabric-runtime/pkg/runtime/transport"
)

type realityCertificates struct {
	roots  *x509.CertPool
	server tls.Certificate
	client tls.Certificate
}

func realityCertificatePair(t *testing.T) realityCertificates {
	t.Helper()
	caPublic, caPrivate, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now()
	ca := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "FABRIC TLS test CA"},
		NotBefore:             now.Add(-time.Hour),
		NotAfter:              now.Add(24 * time.Hour),
		IsCA:                  true,
		BasicConstraintsValid: true,
		KeyUsage:              x509.KeyUsageCertSign,
	}
	caDER, err := x509.CreateCertificate(rand.Reader, ca, ca, caPublic, caPrivate)
	if err != nil {
		t.Fatal(err)
	}
	ca, err = x509.ParseCertificate(caDER)
	if err != nil {
		t.Fatal(err)
	}
	roots := x509.NewCertPool()
	roots.AddCert(ca)
	issue := func(serial int64, usage x509.ExtKeyUsage, name string) tls.Certificate {
		t.Helper()
		public, private, err := ed25519.GenerateKey(rand.Reader)
		if err != nil {
			t.Fatal(err)
		}
		leaf := &x509.Certificate{
			SerialNumber: big.NewInt(serial),
			Subject:      pkix.Name{CommonName: name},
			DNSNames:     []string{name},
			NotBefore:    now.Add(-time.Hour),
			NotAfter:     now.Add(24 * time.Hour),
			KeyUsage:     x509.KeyUsageDigitalSignature,
			ExtKeyUsage:  []x509.ExtKeyUsage{usage},
		}
		der, err := x509.CreateCertificate(rand.Reader, leaf, ca, public, caPrivate)
		if err != nil {
			t.Fatal(err)
		}
		return tls.Certificate{Certificate: [][]byte{der, caDER}, PrivateKey: private}
	}
	return realityCertificates{
		roots:  roots,
		server: issue(2, x509.ExtKeyUsageServerAuth, "fabric.test"),
		client: issue(3, x509.ExtKeyUsageClientAuth, "client.fabric.test"),
	}
}

func realityTransport(t *testing.T, cfg *tls.Config) *Transport {
	t.Helper()
	tr, err := New(WithConfig(cfg))
	if err != nil {
		t.Fatal(err)
	}
	return tr
}

func realityListen(t *testing.T, tr *Transport) transport.Listener {
	t.Helper()
	ln, err := tr.Listen(context.Background(), "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { ln.Close() })
	return ln
}

type realityConnectionResult struct {
	conn transport.Conn
	err  error
}

func realityAccept(ln transport.Listener, ctx context.Context) <-chan realityConnectionResult {
	result := make(chan realityConnectionResult, 1)
	go func() {
		conn, err := ln.Accept(ctx)
		result <- realityConnectionResult{conn: conn, err: err}
	}()
	return result
}

func realityAwait(t *testing.T, result <-chan realityConnectionResult) realityConnectionResult {
	t.Helper()
	select {
	case got := <-result:
		if got.conn != nil {
			t.Cleanup(func() { got.conn.Close() })
		}
		return got
	case <-time.After(3 * time.Second):
		t.Fatal("TLS operation did not return within the test budget")
		return realityConnectionResult{}
	}
}

func realityHandshakeComplete(t *testing.T, conn transport.Conn) tls.ConnectionState {
	t.Helper()
	wrapper, ok := conn.(*transport.ConnWrapper)
	if !ok {
		t.Fatalf("unexpected connection type %T", conn)
	}
	secure, ok := wrapper.Conn.(*tls.Conn)
	if !ok {
		t.Fatalf("unexpected wrapped connection type %T", wrapper.Conn)
	}
	state := secure.ConnectionState()
	if !state.HandshakeComplete {
		t.Fatal("connection was published before TLS handshake completion")
	}
	return state
}

func realityPeerClosed(t *testing.T, conn net.Conn) {
	t.Helper()
	if err := conn.SetReadDeadline(time.Now().Add(2 * time.Second)); err != nil {
		t.Fatal(err)
	}
	_, err := io.Copy(io.Discard, conn)
	var netErr net.Error
	if errors.As(err, &netErr) && netErr.Timeout() {
		t.Fatalf("rejected/canceled connection remained open: %v", err)
	}
}

func TestRealityTLSVerifiedConnectionBoundary(t *testing.T) {
	certs := realityCertificatePair(t)
	for _, version := range []uint16{tls.VersionTLS12, tls.VersionTLS13} {
		for _, scenario := range []string{"trusted", "untrusted", "wrong-name"} {
			t.Run(fmt.Sprintf("%x/%s", version, scenario), func(t *testing.T) {
				server := realityTransport(t, &tls.Config{
					Certificates: []tls.Certificate{certs.server},
					MinVersion:   version,
					MaxVersion:   version,
				})
				ln := realityListen(t, server)
				ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
				defer cancel()
				accepted := realityAccept(ln, ctx)
				cfg := &tls.Config{RootCAs: certs.roots, ServerName: "fabric.test", MinVersion: version, MaxVersion: version}
				if scenario == "untrusted" {
					cfg.RootCAs = x509.NewCertPool()
				}
				if scenario == "wrong-name" {
					cfg.ServerName = "other.fabric.test"
				}
				client := realityTransport(t, cfg)
				conn, err := client.Dial(ctx, ln.Addr().String())
				if conn != nil {
					t.Cleanup(func() { conn.Close() })
				}
				got := realityAwait(t, accepted)
				if scenario != "trusted" {
					if conn != nil || !errors.Is(err, transport.ErrTLSFailure) {
						t.Fatalf("unverified Dial published conn=%v, err=%v", conn, err)
					}
					if got.conn != nil || got.err == nil {
						t.Fatalf("rejected handshake published conn=%v, err=%v", got.conn, got.err)
					}
					return
				}
				if err != nil || got.err != nil {
					t.Fatalf("trusted handshake: Dial=%v, Accept=%v", err, got.err)
				}
				if len(realityHandshakeComplete(t, conn).VerifiedChains) == 0 {
					t.Fatal("client did not verify the server chain")
				}
				realityHandshakeComplete(t, got.conn)
				// Operation cancellation must not close established connections.
				cancel()
				deadline := time.Now().Add(time.Second)
				conn.SetWriteDeadline(deadline)
				got.conn.SetReadDeadline(deadline)
				if _, err := conn.Write([]byte("ok")); err != nil {
					t.Fatal(err)
				}
				payload := make([]byte, 2)
				if _, err := io.ReadFull(got.conn, payload); err != nil || string(payload) != "ok" {
					t.Fatalf("established connection after cancellation: payload=%q, err=%v", payload, err)
				}
			})
		}
	}
}

func TestRealityTLSMutualAuthenticationBoundary(t *testing.T) {
	certs := realityCertificatePair(t)
	for _, version := range []uint16{tls.VersionTLS12, tls.VersionTLS13} {
		for _, supplied := range []bool{false, true} {
			t.Run(fmt.Sprintf("%x/client-certificate=%v", version, supplied), func(t *testing.T) {
				server := realityTransport(t, &tls.Config{
					Certificates: []tls.Certificate{certs.server},
					ClientAuth:   tls.RequireAndVerifyClientCert,
					ClientCAs:    certs.roots,
					MinVersion:   version,
					MaxVersion:   version,
				})
				ln := realityListen(t, server)
				ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
				defer cancel()
				accepted := realityAccept(ln, ctx)
				cfg := &tls.Config{RootCAs: certs.roots, ServerName: "fabric.test", MinVersion: version, MaxVersion: version}
				if supplied {
					cfg.Certificates = []tls.Certificate{certs.client}
				}
				conn, err := realityTransport(t, cfg).Dial(ctx, ln.Addr().String())
				if conn != nil {
					t.Cleanup(func() { conn.Close() })
				}
				got := realityAwait(t, accepted)
				if !supplied {
					if got.conn != nil || got.err == nil {
						t.Fatalf("missing client certificate published conn=%v, err=%v", got.conn, got.err)
					}
					// TLS 1.3 may deliver the server's rejection on the client's next I/O.
					if conn != nil {
						conn.SetReadDeadline(time.Now().Add(time.Second))
						_, err = conn.Read(make([]byte, 1))
						var netErr net.Error
						if err == nil || (errors.As(err, &netErr) && netErr.Timeout()) {
							t.Fatalf("client did not observe mutual TLS rejection: %v", err)
						}
					} else if err == nil {
						t.Fatal("missing client certificate returned nil connection and nil error")
					}
					return
				}
				if err != nil || got.err != nil {
					t.Fatalf("mutual TLS: Dial=%v, Accept=%v", err, got.err)
				}
				if len(realityHandshakeComplete(t, got.conn).VerifiedChains) == 0 {
					t.Fatal("server did not verify the client chain")
				}
				realityHandshakeComplete(t, conn)
			})
		}
	}
}

func TestRealityTLSAcceptCancellationPreservesListener(t *testing.T) {
	certs := realityCertificatePair(t)
	ln := realityListen(t, realityTransport(t, &tls.Config{Certificates: []tls.Certificate{certs.server}}))
	waitingCtx, stopWaiting := context.WithCancel(context.Background())
	defer stopWaiting()
	waiting := realityAccept(ln, waitingCtx)
	deadlineCtx, stopDeadline := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer stopDeadline()
	expired := realityAwait(t, realityAccept(ln, deadlineCtx))
	if expired.conn != nil || !errors.Is(expired.err, context.DeadlineExceeded) || !errors.Is(expired.err, transport.ErrTimeout) {
		t.Fatalf("Accept deadline: conn=%v, err=%v", expired.conn, expired.err)
	}
	stopWaiting()
	canceled := realityAwait(t, waiting)
	if canceled.conn != nil || !errors.Is(canceled.err, context.Canceled) {
		t.Fatalf("Accept cancellation: conn=%v, err=%v", canceled.conn, canceled.err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	accepted := realityAccept(ln, ctx)
	conn, err := realityTransport(t, &tls.Config{RootCAs: certs.roots, ServerName: "fabric.test"}).Dial(ctx, ln.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	got := realityAwait(t, accepted)
	if got.err != nil {
		t.Fatalf("listener remained interrupted after cancellation: %v", got.err)
	}
	realityHandshakeComplete(t, got.conn)
}

func TestRealityTLSHandshakeTimeoutClosesPeer(t *testing.T) {
	certs := realityCertificatePair(t)
	server := realityTransport(t, &tls.Config{Certificates: []tls.Certificate{certs.server}})
	server.dialTimeout = 100 * time.Millisecond
	ln := realityListen(t, server)
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	started := time.Now()
	accepted := realityAccept(ln, ctx)
	raw, err := net.DialTimeout("tcp", ln.Addr().String(), time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer raw.Close()
	got := realityAwait(t, accepted)
	if got.conn != nil || !errors.Is(got.err, transport.ErrTimeout) || !errors.Is(got.err, context.DeadlineExceeded) {
		t.Fatalf("stalled handshake: conn=%v, err=%v", got.conn, got.err)
	}
	if elapsed := time.Since(started); elapsed >= time.Second {
		t.Fatalf("transport handshake timeout was not applied: %v", elapsed)
	}
	realityPeerClosed(t, raw)
}

func TestRealityTLSPendingHandshakeCancellation(t *testing.T) {
	certs := realityCertificatePair(t)
	for _, action := range []string{"cancel", "close"} {
		t.Run(action, func(t *testing.T) {
			entered := make(chan struct{}, 1)
			cfg := &tls.Config{Certificates: []tls.Certificate{certs.server}}
			cfg.GetConfigForClient = func(hello *tls.ClientHelloInfo) (*tls.Config, error) {
				entered <- struct{}{}
				<-hello.Context().Done()
				return nil, hello.Context().Err()
			}
			ln := realityListen(t, realityTransport(t, cfg))
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			accepted := realityAccept(ln, ctx)
			clientCtx, stopClient := context.WithTimeout(context.Background(), 2*time.Second)
			defer stopClient()
			clientTransport := realityTransport(t, &tls.Config{RootCAs: certs.roots, ServerName: "fabric.test"})
			clientResult := make(chan realityConnectionResult, 1)
			go func() {
				conn, err := clientTransport.Dial(clientCtx, ln.Addr().String())
				clientResult <- realityConnectionResult{conn: conn, err: err}
			}()
			select {
			case <-entered:
			case <-time.After(time.Second):
				t.Fatal("server never entered the TLS handshake")
			}
			if action == "cancel" {
				cancel()
			} else if err := ln.Close(); err != nil {
				t.Fatal(err)
			}
			got := realityAwait(t, accepted)
			if got.conn != nil || got.err == nil {
				t.Fatalf("interrupted handshake published conn=%v, err=%v", got.conn, got.err)
			}
			if !errors.Is(got.err, context.Canceled) {
				t.Fatalf("handshake cancellation cause was lost: %v", got.err)
			}
			if action == "close" && !errors.Is(got.err, net.ErrClosed) {
				t.Fatalf("listener closure cause was lost: %v", got.err)
			}
			client := realityAwait(t, clientResult)
			if client.conn != nil || client.err == nil {
				t.Fatalf("peer handshake survived cancellation: conn=%v, err=%v", client.conn, client.err)
			}
		})
	}
}

func TestRealityTLSDialTimeoutAndCancellationClosePeer(t *testing.T) {
	certs := realityCertificatePair(t)
	for _, action := range []string{"transport-timeout", "caller-timeout", "cancel"} {
		t.Run(action, func(t *testing.T) {
			ln, err := net.ListenTCP("tcp", &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1)})
			if err != nil {
				t.Fatal(err)
			}
			defer ln.Close()
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			defer cancel()
			client := realityTransport(t, &tls.Config{RootCAs: certs.roots, ServerName: "fabric.test"})
			if action == "transport-timeout" {
				client.dialTimeout = 100 * time.Millisecond
			}
			if action == "caller-timeout" {
				var stop context.CancelFunc
				ctx, stop = context.WithTimeout(ctx, 100*time.Millisecond)
				defer stop()
			}
			started := time.Now()
			result := make(chan realityConnectionResult, 1)
			go func() {
				conn, err := client.Dial(ctx, ln.Addr().String())
				result <- realityConnectionResult{conn: conn, err: err}
			}()
			ln.SetDeadline(time.Now().Add(time.Second))
			raw, err := ln.Accept()
			if err != nil {
				t.Fatal(err)
			}
			defer raw.Close()
			if action == "cancel" {
				cancel()
			}
			got := realityAwait(t, result)
			if got.conn != nil || got.err == nil {
				t.Fatalf("stalled Dial published conn=%v, err=%v", got.conn, got.err)
			}
			if action == "cancel" {
				if !errors.Is(got.err, context.Canceled) {
					t.Fatalf("Dial cancellation cause was lost: %v", got.err)
				}
			} else if !errors.Is(got.err, transport.ErrTimeout) || !errors.Is(got.err, context.DeadlineExceeded) {
				t.Fatalf("Dial deadline cause was lost: %v", got.err)
			}
			if action == "transport-timeout" && time.Since(started) >= time.Second {
				t.Fatalf("transport Dial timeout was not applied: %v", time.Since(started))
			}
			realityPeerClosed(t, raw)
		})
	}
}

func TestRealityTLSListenContextAndCertificateRequired(t *testing.T) {
	certs := realityCertificatePair(t)
	tr := realityTransport(t, &tls.Config{Certificates: []tls.Certificate{certs.server}})
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	ln, err := tr.Listen(ctx, "127.0.0.1:0")
	if ln != nil {
		ln.Close()
	}
	if ln != nil || !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled Listen: listener=%v, err=%v", ln, err)
	}
	conn, err := tr.Dial(ctx, "127.0.0.1:1")
	if conn != nil {
		conn.Close()
	}
	if conn != nil || !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled Dial: conn=%v, err=%v", conn, err)
	}
	ln, err = realityTransport(t, &tls.Config{}).Listen(context.Background(), "127.0.0.1:0")
	if ln != nil {
		ln.Close()
	}
	if ln != nil || err == nil {
		t.Fatalf("certificate-free server Listen: listener=%v, err=%v", ln, err)
	}
}

func TestRealityTLSHealthIsPassiveAndMetadataStable(t *testing.T) {
	tr, err := New()
	if err != nil {
		t.Fatal(err)
	}
	health := tr.Health(context.Background())
	if !health.Alive || health.Latency != 0 || !strings.Contains(health.Error, "passive") || !strings.Contains(health.Error, "not probed") {
		t.Fatalf("health overstated endpoint evidence: %+v", health)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if health := tr.Health(ctx); health.Alive || !strings.Contains(health.Error, context.Canceled.Error()) {
		t.Fatalf("canceled health reported ready: %+v", health)
	}
	if health := (&Transport{}).Health(context.Background()); health.Alive || health.Error == "" {
		t.Fatalf("missing configuration reported ready: %+v", health)
	}
	invalid := realityTransport(t, &tls.Config{MinVersion: tls.VersionTLS13, MaxVersion: tls.VersionTLS12})
	if health := invalid.Health(context.Background()); health.Alive || health.Error == "" {
		t.Fatalf("contradictory TLS versions reported ready: %+v", health)
	}
	wantInfo := transport.TransportInfo{
		Name:        "tls",
		Version:     "1.0.0",
		Security:    transport.SecurityStream,
		Reliability: transport.ReliabilityReliable,
		Latency:     transport.LatencyMedium,
		MuxCapable:  false,
		Platforms:   []string{"linux", "darwin", "windows"},
	}
	if got := tr.Info(); !reflect.DeepEqual(got, wantInfo) {
		t.Fatalf("transport metadata changed: got=%+v, want=%+v", got, wantInfo)
	}
	wantCaps := transport.TransportCapabilities{Encryption: true, Ordered: true, Reliable: true, FlowControl: true, Congestion: true}
	if got := tr.Capabilities(); got != wantCaps {
		t.Fatalf("transport capabilities changed: got=%+v, want=%+v", got, wantCaps)
	}
}
