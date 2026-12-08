package tcp

import (
	"context"
	"errors"
	"testing"
	"time"
)

func TestAcceptCancellationLeavesListenerReusable(t *testing.T) {
	tr := New()
	ln, e := tr.Listen(context.Background(), "127.0.0.1:0")
	if e != nil {
		t.Fatal(e)
	}
	defer ln.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	if c, e := ln.Accept(ctx); c != nil || !errors.Is(e, context.DeadlineExceeded) {
		t.Fatalf("canceled accept: %v %v", c, e)
	}
	ctx2, cancel2 := context.WithTimeout(context.Background(), time.Second)
	defer cancel2()
	done := make(chan error, 1)
	go func() {
		c, e := ln.Accept(ctx2)
		if c != nil {
			c.Close()
		}
		done <- e
	}()
	c, e := tr.Dial(ctx2, ln.Addr().String())
	if e != nil {
		t.Fatal(e)
	}
	c.Close()
	if e = <-done; e != nil {
		t.Fatalf("reused listener: %v", e)
	}
}

func TestHealthCarriesPassiveProvenanceAndCancellation(t *testing.T) {
	tr := New()
	h := tr.Health(context.Background())
	if !h.Alive || h.Error == "" || h.Latency != 0 {
		t.Fatalf("invented endpoint evidence: %+v", h)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if h = tr.Health(ctx); h.Alive || h.Error == "" {
		t.Fatalf("canceled health reported alive: %+v", h)
	}
}
