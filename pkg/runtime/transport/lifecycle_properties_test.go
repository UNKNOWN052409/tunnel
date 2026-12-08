package transport

import (
	"errors"
	"sync"
	"sync/atomic"
	"testing"
)

type closingTransport struct {
	capabilityTransport
	calls atomic.Int32
	err   error
}

func (t *closingTransport) Close() error { t.calls.Add(1); return t.err }
func TestManagerShutdownClosesOnceAndPreservesAllErrors(t *testing.T) {
	m := NewManager(nil)
	e1, e2 := errors.New("one"), errors.New("two")
	a, b := &closingTransport{capabilityTransport: capabilityTransport{name: "a"}, err: e1}, &closingTransport{capabilityTransport: capabilityTransport{name: "b"}, err: e2}
	if e := m.Register(a, 1); e != nil {
		t.Fatal(e)
	}
	if e := m.Register(b, 1); e != nil {
		t.Fatal(e)
	}
	e := m.Shutdown()
	if !errors.Is(e, e1) || !errors.Is(e, e2) {
		t.Fatalf("lost close errors: %v", e)
	}
	if e = m.Shutdown(); e != nil {
		t.Fatal(e)
	}
	if a.calls.Load() != 1 || b.calls.Load() != 1 || len(m.Registry().List()) != 0 {
		t.Fatal("shutdown did not release registered transports exactly once")
	}
	if e = m.Register(a, 1); !errors.Is(e, ErrTransportClosed) {
		t.Fatalf("registration after shutdown: %v", e)
	}
}
func TestConcurrentManagerShutdownPublishesOneClose(t *testing.T) {
	m := NewManager(nil)
	tr := &closingTransport{capabilityTransport: capabilityTransport{name: "one"}}
	if e := m.Register(tr, 1); e != nil {
		t.Fatal(e)
	}
	var wg sync.WaitGroup
	for i := 0; i < 32; i++ {
		wg.Add(1)
		go func() { defer wg.Done(); m.Shutdown() }()
	}
	wg.Wait()
	if tr.calls.Load() != 1 {
		t.Fatalf("Close called %d times", tr.calls.Load())
	}
}
