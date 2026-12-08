package transport

import (
	"context"
	"fmt"
	"testing"
)

type capabilityTransport struct {
	caps TransportCapabilities
	name string
}

func (t capabilityTransport) Dial(context.Context, string) (Conn, error) {
	return nil, ErrNetworkFailure
}
func (t capabilityTransport) Listen(context.Context, string) (Listener, error) {
	return nil, ErrNetworkFailure
}
func (t capabilityTransport) Info() TransportInfo                    { return TransportInfo{Name: t.name} }
func (t capabilityTransport) Capabilities() TransportCapabilities    { return t.caps }
func (t capabilityTransport) Health(context.Context) TransportHealth { return TransportHealth{} }
func maskCapabilities(mask int) TransportCapabilities {
	return TransportCapabilities{Encryption: mask&1 != 0, Multiplex: mask&2 != 0, Ordered: mask&4 != 0, Reliable: mask&8 != 0, FlowControl: mask&16 != 0, Congestion: mask&32 != 0, Datagram: mask&64 != 0}
}

func TestRequiredCapabilitiesAreMandatory(t *testing.T) {
	for required := 0; required < 128; required++ {
		for actual := 0; actual < 128; actual++ {
			r := NewRegistry()
			candidate := capabilityTransport{caps: maskCapabilities(actual), name: "candidate"}
			if err := r.Register(candidate, 1000000); err != nil {
				t.Fatal(err)
			}
			want := required&actual == required
			_, err := r.SelectByCapability(maskCapabilities(required))
			if (err == nil) != want {
				t.Fatalf("required=%07b actual=%07b: selected=%v want=%v", required, actual, err == nil, want)
			}
			_, err = r.SelectByPreference(maskCapabilities(required), []string{"candidate"})
			if (err == nil) != want {
				t.Fatalf("preference bypass: required=%07b actual=%07b selected=%v", required, actual, err == nil)
			}
		}
	}
}

func TestSelectionPriorityCannotOverrideEncryption(t *testing.T) {
	r := NewRegistry()
	for i, caps := range []TransportCapabilities{{}, {Encryption: true}} {
		if err := r.Register(capabilityTransport{caps: caps, name: fmt.Sprint(i)}, 1000-i*2000); err != nil {
			t.Fatal(err)
		}
	}
	for _, preference := range [][]string{nil, {"0", "1"}} {
		selected, err := r.SelectByPreference(TransportCapabilities{Encryption: true}, preference)
		if err != nil || !selected.Capabilities().Encryption {
			t.Fatalf("encryption requirement lost: %v", err)
		}
	}
}
