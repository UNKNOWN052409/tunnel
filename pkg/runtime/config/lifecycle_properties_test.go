package config

import (
	"sync"
	"testing"
)

func TestManagerCloseIsIdempotentUnderConcurrentCalls(t *testing.T) {
	for round := 0; round < 32; round++ {
		manager := NewManager("")
		var callers sync.WaitGroup
		callers.Add(32)
		for i := 0; i < 32; i++ {
			go func() { defer callers.Done(); manager.Close() }()
		}
		callers.Wait()
		manager.Close()
		select {
		case <-manager.done:
		default:
			t.Fatal("Close did not signal manager shutdown")
		}
	}
}
