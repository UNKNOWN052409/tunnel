package tunnel

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"io"
	"testing"
	"time"
)

type authWire struct {
	io.Reader
	bytes.Buffer
}

func (w *authWire) Read(p []byte) (int, error) { return w.Reader.Read(p) }
func authPacket(peer, credential string) []byte {
	p := make([]byte, 4+len(peer)+len(credential))
	binary.BigEndian.PutUint16(p, uint16(len(peer)))
	copy(p[2:], peer)
	binary.BigEndian.PutUint16(p[2+len(peer):], uint16(len(credential)))
	copy(p[4+len(peer):], credential)
	return p
}
func TestAuthenticationFailsClosed(t *testing.T) {
	for _, test := range []struct {
		name, cred string
		auth       Authenticator
	}{
		{"empty credential", "", NewPSKAuthenticator("secret")},
		{"unconfigured verifier", "secret", nil},
		{"bad credential", "wrong", NewPSKAuthenticator("secret")},
	} {
		t.Run(test.name, func(t *testing.T) {
			st := NewServerTunnel(nil, TunnelIdentity{}, DefaultTunnelCapabilities(), WithServerAuth(test.auth))
			defer st.sessionMgr.StopReaper()
			wire := &authWire{Reader: bytes.NewReader(authPacket("client", test.cred))}
			peer, err := st.performServerAuth(context.Background(), wire)
			if !errors.Is(err, ErrAuthenticationFailed) || peer != "" {
				t.Fatalf("unauthorized peer accepted: peer=%q err=%v status=%v", peer, err, wire.Bytes())
			}
			if len(wire.Bytes()) != 1 || wire.Bytes()[0] == 0 {
				t.Fatalf("successful status for failed authentication: %v", wire.Bytes())
			}
		})
	}
}
func TestClientRejectsOversizedIdentity(t *testing.T) {
	ct := NewClientTunnel(nil, TunnelIdentity{}, DefaultTunnelCapabilities(), WithClientAuth(NewPSKAuthenticator("secret")))
	defer ct.sessionMgr.StopReaper()
	wire := &authWire{Reader: bytes.NewReader([]byte{0})}
	if err := ct.performAuthHandshake(context.Background(), wire, TunnelIdentity{PeerID: string(bytes.Repeat([]byte{'a'}, 65536)), Credential: "secret"}); err == nil {
		t.Fatal("oversized identity accepted")
	}
	if wire.Len() != 0 {
		t.Fatal("malformed identity was sent before validation")
	}
}
func TestMuxLargeWriteIntegrity(t *testing.T) {
	a, b := newPipeConn()
	ma, mb := newMultiplexer(a), newMultiplexer(b)
	ma.Start()
	mb.Start()
	defer ma.Close()
	defer mb.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	ca, err := ma.OpenChannel(ctx)
	if err != nil {
		t.Fatal(err)
	}
	cb, err := mb.AcceptChannel(ctx)
	if err != nil {
		t.Fatal(err)
	}
	data := bytes.Repeat([]byte("fabric-integrity"), 200000)
	done := make(chan error, 2)
	go func() {
		n, e := ca.Write(data)
		if e == nil && n != len(data) {
			e = io.ErrShortWrite
		}
		done <- e
	}()
	go func() {
		got := make([]byte, len(data))
		_, e := io.ReadFull(cb, got)
		if e == nil && sha256.Sum256(got) != sha256.Sum256(data) {
			e = errors.New("checksum mismatch")
		}
		done <- e
	}()
	for i := 0; i < 2; i++ {
		select {
		case e := <-done:
			if e != nil {
				t.Fatal(e)
			}
		case <-ctx.Done():
			t.Fatal("large write stalled beyond initial credit window")
		}
	}
}
func TestChannelReadDeadlineInterruptsWait(t *testing.T) {
	a, b := newPipeConn()
	ma, mb := newMultiplexer(a), newMultiplexer(b)
	ma.Start()
	mb.Start()
	defer ma.Close()
	defer mb.Close()
	ca, err := ma.OpenChannel(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if _, err = mb.AcceptChannel(context.Background()); err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { _, e := ca.Read(make([]byte, 1)); done <- e }()
	ca.SetReadDeadline(time.Now().Add(30 * time.Millisecond))
	select {
	case e := <-done:
		if e == nil {
			t.Fatal("read deadline returned success")
		}
	case <-time.After(250 * time.Millisecond):
		t.Fatal("read ignores deadline")
	}
}
func TestPeerLossUnblocksChannelRead(t *testing.T) {
	a, b := newPipeConn()
	ma, mb := newMultiplexer(a), newMultiplexer(b)
	ma.Start()
	mb.Start()
	defer ma.Close()
	ca, err := ma.OpenChannel(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if _, err = mb.AcceptChannel(context.Background()); err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { _, e := ca.Read(make([]byte, 1)); done <- e }()
	mb.Close()
	select {
	case e := <-done:
		if e == nil {
			t.Fatal("peer loss returned success")
		}
	case <-time.After(250 * time.Millisecond):
		t.Fatal("read remains blocked after peer loss")
	}
}
