package tunnel

import (
	"context"
	"crypto/tls"
	"testing"

	transporttls "github.com/fabric/fabric-runtime/pkg/runtime/transport/tls"
)

func TestClientRejectsTLSWithoutServerIdentityVerification(t *testing.T) {
	tr, err := transporttls.New(transporttls.WithConfig(&tls.Config{InsecureSkipVerify: true}))
	if err != nil {
		t.Fatal(err)
	}
	client := NewClientTunnel(tr, TunnelIdentity{PeerID: "client", Credential: "secret"}, DefaultTunnelCapabilities(), WithClientAuth(NewPSKAuthenticator("secret")))
	defer client.Close()
	_, err = client.Dial(context.Background(), TunnelEndpoint{Address: "127.0.0.1:1"})
	if err == nil || err.Error() != "tunnel: server certificate verification is required" {
		t.Fatalf("unsafe identity policy reached network dial: %v", err)
	}
}
