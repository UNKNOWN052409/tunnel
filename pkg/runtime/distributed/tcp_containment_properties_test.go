package distributed

import (
	"errors"
	"fmt"
	"sync/atomic"
	"testing"
)

func TestTCPFederationRejectsAllConfigurations(t *testing.T) {
	for _, mtls := range []bool{false, true} {
		for _, token := range []string{"", "configured-test-token"} {
			for _, address := range []string{"", "127.0.0.1:0", "0.0.0.0:0", "not-an-endpoint"} {
				t.Run(fmt.Sprintf("mtls=%t/token=%t/address=%s", mtls, token != "", address), func(t *testing.T) {
					cfg := DefaultConfig()
					cfg.EnableMutualTLS = mtls
					cfg.TrustToken = token
					cfg.TLSCertFile = "nonexistent-containment-cert.pem"
					cfg.TLSKeyFile = "nonexistent-containment-key.pem"
					cfg.TLSRootCAFile = "nonexistent-containment-ca.pem"
					transport, err := NewTCPTransport(cfg, address)
					if transport != nil {
						transport.Stop()
						t.Fatal("unsupported network transport returned a usable instance")
					}
					if !errors.Is(err, errors.ErrUnsupported) {
						t.Fatalf("want unsupported before bind or credential loading, got %v", err)
					}
				})
			}
		}
	}
}

func TestTCPFederationRejectsBeforeEndpointValidation(t *testing.T) {
	for _, address := range []string{"not-an-endpoint", "127.0.0.1:not-a-port", "[invalid-ipv6]:0"} {
		t.Run(address, func(t *testing.T) {
			cfg := DefaultConfig()
			cfg.ListenAddr = address
			transport, err := NewTCPTransport(cfg, address)
			if transport != nil {
				transport.Stop()
				t.Fatal("unsupported constructor returned a transport")
			}
			if !errors.Is(err, errors.ErrUnsupported) {
				t.Fatalf("endpoint setup took precedence over unsupported contract: %v", err)
			}
		})
	}
}

func TestTCPFederationOperationsCannotDial(t *testing.T) {
	transport := &TCPTransport{}
	var resolutions atomic.Int64
	transport.SetAddrResolver(func(NodeID) (string, bool) {
		resolutions.Add(1)
		return "not-an-endpoint", true
	})
	for _, peer := range []NodeID{"", "peer"} {
		for _, scope := range []SyncScope{0, SyncCapabilities | SyncNodeMetadata | SyncClusterState} {
			batch, err := transport.RequestFullSync(peer, scope)
			if batch != nil || !errors.Is(err, errors.ErrUnsupported) {
				t.Fatalf("full request returned batch=%v error=%v", batch, err)
			}
			batch, err = transport.RequestDeltaSync(peer, scope, NewVersionVector())
			if batch != nil || !errors.Is(err, errors.ErrUnsupported) {
				t.Fatalf("delta request returned batch=%v error=%v", batch, err)
			}
			for _, outgoing := range []*SyncBatch{nil, {Complete: true}} {
				if err := transport.SendSyncBatch(peer, outgoing); !errors.Is(err, errors.ErrUnsupported) {
					t.Fatalf("send returned %v", err)
				}
			}
		}
	}
	conn, err := transport.getConn("peer", "not-an-endpoint")
	if conn != nil || !errors.Is(err, errors.ErrUnsupported) {
		t.Fatalf("connection helper returned conn=%v error=%v", conn, err)
	}
	if resolutions.Load() != 0 || transport.LocalAddr() != "" {
		t.Fatalf("unsupported operations resolved peers or exposed a listener: resolutions=%d address=%q", resolutions.Load(), transport.LocalAddr())
	}
	for name, value := range transport.Stats() {
		if value != 0 {
			t.Fatalf("unsupported operation changed %s to %d", name, value)
		}
	}
}
