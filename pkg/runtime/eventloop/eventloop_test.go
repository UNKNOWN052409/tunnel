package eventloop

import (
	"context"
	"testing"
)

func TestPollerWithNoopDriver(t *testing.T) {
	driver := &noopDriver{}
	poller := NewPoller(driver)
	if poller == nil {
		t.Fatal("NewPoller must not return nil")
	}
	if poller.Running() {
		t.Error("poller should not be running before Dispatch")
	}
}

func TestPollerRegisterUnregister(t *testing.T) {
	driver := &noopDriver{}
	poller := NewPoller(driver)

	err := poller.RegisterFD(42, EventRead, func(e Event) {})
	if err != nil {
		t.Fatalf("RegisterFD failed: %v", err)
	}

	err = poller.UnregisterFD(42)
	if err != nil {
		t.Fatalf("UnregisterFD failed: %v", err)
	}
}

func TestPollerModifyFD(t *testing.T) {
	driver := &noopDriver{}
	poller := NewPoller(driver)
	if err := poller.RegisterFD(1, EventRead, func(e Event) {}); err != nil {
		t.Fatal(err)
	}
	if err := poller.ModifyFD(1, EventRead|EventWrite); err != nil {
		t.Fatalf("ModifyFD failed: %v", err)
	}
}

func TestPollerClose(t *testing.T) {
	driver := &noopDriver{}
	poller := NewPoller(driver)
	if err := poller.Close(); err != nil {
		t.Fatalf("Close failed: %v", err)
	}
}

func TestEventLoopNew(t *testing.T) {
	el := NewEventLoop(EventLoopConfig{PollerCount: 2})
	if el == nil {
		t.Fatal("NewEventLoop must not return nil")
	}
}

func TestEventLoopInitAndShutdown(t *testing.T) {
	el := NewEventLoop(EventLoopConfig{PollerCount: 1})
	ctx, cancel := context.WithCancel(context.Background())

	if err := el.Init(ctx); err != nil {
		t.Fatalf("Init failed: %v", err)
	}

	cancel() // signal poller goroutine to exit
	el.Shutdown()
}

func TestEventLoopInitZeroPollers(t *testing.T) {
	el := NewEventLoop(EventLoopConfig{PollerCount: 0})
	ctx, cancel := context.WithCancel(context.Background())

	if err := el.Init(ctx); err != nil {
		t.Fatalf("Init failed: %v", err)
	}

	cancel() // signal poller goroutine to exit
	el.Shutdown()
}

func TestEventTypeConstants(t *testing.T) {
	if EventRead != 1<<0 {
		t.Errorf("EventRead should be 1, got %d", EventRead)
	}
	if EventWrite != 1<<1 {
		t.Errorf("EventWrite should be 2, got %d", EventWrite)
	}
	if EventError != 1<<2 {
		t.Errorf("EventError should be 4, got %d", EventError)
	}
}

func TestNoopDriver(t *testing.T) {
	driver := &noopDriver{}
	if err := driver.Register(1, EventRead); err != nil {
		t.Errorf("noop Register failed: %v", err)
	}
	if err := driver.Unregister(1); err != nil {
		t.Errorf("noop Unregister failed: %v", err)
	}
	if err := driver.Modify(1, EventRead); err != nil {
		t.Errorf("noop Modify failed: %v", err)
	}
	events, err := driver.Poll(10)
	if err != nil {
		t.Errorf("noop Poll failed: %v", err)
	}
	if len(events) != 0 {
		t.Errorf("noop Poll should return empty events, got %d", len(events))
	}
	if err := driver.Close(); err != nil {
		t.Errorf("noop Close failed: %v", err)
	}
}
