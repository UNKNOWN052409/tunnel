package realitylab

import (
	"errors"
	"io"
	"sync"
	"testing"
)

var errConcurrentReadInterrupted = errors.New("read interrupted by close")

type concurrentCloseBody struct {
	started chan struct{}
	release chan struct{}
	once    sync.Once
}

func (b *concurrentCloseBody) Read([]byte) (int, error) {
	b.once.Do(func() { close(b.started) })
	<-b.release
	return 0, errConcurrentReadInterrupted
}

func (b *concurrentCloseBody) Close() error {
	select {
	case <-b.release:
	default:
		close(b.release)
	}
	return nil
}

func TestMeasuredBodyConcurrentReadCloseIsRaceFree(t *testing.T) {
	underlying := &concurrentCloseBody{
		started: make(chan struct{}),
		release: make(chan struct{}),
	}
	record := (&observation{}).add("test", "object", nil, 1)
	body := &measuredBody{body: underlying, record: record}

	readDone := make(chan error, 1)
	go func() {
		_, err := body.Read(make([]byte, 1))
		readDone <- err
	}()
	<-underlying.started

	if err := body.Close(); err != nil {
		t.Fatal(err)
	}
	if err := <-readDone; !errors.Is(err, errConcurrentReadInterrupted) {
		t.Fatalf("read error = %v, want %v", err, errConcurrentReadInterrupted)
	}
	if _, err := io.ReadAll(body); !errors.Is(err, io.ErrClosedPipe) {
		t.Fatalf("read after close = %v, want %v", err, io.ErrClosedPipe)
	}
}
