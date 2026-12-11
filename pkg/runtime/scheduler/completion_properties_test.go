package scheduler

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/fabric/fabric-runtime/pkg/runtime/core"
)

func TestSubmitAndWaitCompletionOwnershipProperties(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	s := New(Config{WorkerCount: 2, GlobalQueueSize: 64, LocalQueueSize: 64, MaxInflight: 64, TaskTimeout: 5 * time.Second}, nil)
	if err := s.Start(ctx); err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := s.Stop(context.Background()); err != nil {
			t.Error(err)
		}
	}()

	for index := 0; index < 32; index++ {
		var expected error
		if index%2 != 0 {
			expected = errors.New("owned completion result")
		}
		entered := make(chan struct{})
		release := make(chan struct{})
		var once sync.Once
		unblock := func() { once.Do(func() { close(release) }) }
		t.Cleanup(unblock)
		done := make(chan error, 1)
		go func() {
			done <- s.SubmitAndWait(ctx, core.PriorityNormal, func(context.Context) error {
				close(entered)
				select {
				case <-release:
					return expected
				case <-ctx.Done():
					return ctx.Err()
				}
			})
		}()
		select {
		case <-entered:
		case <-ctx.Done():
			t.Fatal("task did not enter")
		}
		select {
		case got := <-done:
			t.Fatalf("wait returned before callback completion: %v", got)
		default:
		}
		unblock()
		select {
		case got := <-done:
			if got != expected {
				t.Fatalf("result=%v, want exact callback result %v", got, expected)
			}
		case <-ctx.Done():
			t.Fatal("completed callback was not published")
		}
	}
}

func TestSubmitAndWaitCanceledReaderCannotBlockWorker(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	s := New(Config{WorkerCount: 1, GlobalQueueSize: 8, LocalQueueSize: 8, MaxInflight: 8, TaskTimeout: 5 * time.Second}, nil)
	if err := s.Start(ctx); err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := s.Stop(context.Background()); err != nil {
			t.Error(err)
		}
	}()
	entered := make(chan struct{})
	release := make(chan struct{})
	var once sync.Once
	unblock := func() { once.Do(func() { close(release) }) }
	defer unblock()
	waitCtx, stopWait := context.WithCancel(ctx)
	defer stopWait()
	done := make(chan error, 1)
	go func() {
		done <- s.SubmitAndWait(waitCtx, core.PriorityNormal, func(context.Context) error {
			close(entered)
			select {
			case <-release:
				return nil
			case <-ctx.Done():
				return ctx.Err()
			}
		})
	}()
	select {
	case <-entered:
	case <-ctx.Done():
		t.Fatal("task did not enter")
	}
	stopWait()
	select {
	case got := <-done:
		if got != context.Canceled {
			t.Fatalf("wait result=%v, want cancellation", got)
		}
	case <-ctx.Done():
		t.Fatal("waiter did not honor cancellation")
	}
	unblock()
	if err := s.SubmitAndWait(ctx, core.PriorityNormal, func(context.Context) error { return nil }); err != nil {
		t.Fatalf("single worker could not finish a subsequent task: %v", err)
	}
}
