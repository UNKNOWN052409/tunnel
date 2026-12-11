package forward

import (
	"context"
	"fmt"
	"io"
	"sync"
	"time"
)

// CopyStats counts payload bytes accepted by destination Write calls, excluding framing and TLS.
type CopyStats struct {
	LeftToRight uint64
	RightToLeft uint64
}

type bridgeEvent struct {
	kind uint8

	direction int
	bytes     uint64
	err       error
}
type closeWriter interface{ CloseWrite() error }
type completionStream interface {
	sendCompletion() error
	awaitCompletion() error
	finishCompletion()
}
type deadlineWriter interface{ SetWriteDeadline(time.Time) error }
type deadlineReader interface{ SetReadDeadline(time.Time) error }

func abortTCP(stream io.ReadWriteCloser) {
	if setter, ok := stream.(interface{ SetLinger(int) error }); ok {
		_ = setter.SetLinger(0)
	}
}

// Bridge owns both streams until return. Close must interrupt their blocked I/O.
// EOF half-closes the destination; failure or context cancellation closes both streams.
func Bridge(ctx context.Context, left, right io.ReadWriteCloser) (CopyStats, error) {
	return bridge(ctx, left, right, nil)
}

func bridge(ctx context.Context, left, right io.ReadWriteCloser, metrics *counters) (CopyStats, error) {
	if left == nil || right == nil {
		return CopyStats{}, fmt.Errorf("forward: bridge requires two streams")
	}
	if _, bounded := ctx.Deadline(); !bounded {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, DefaultStreamTimeout)
		defer cancel()
	}
	bridgeCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	var once sync.Once
	closeBoth := func() {
		once.Do(func() {
			// Deadlines interrupt network I/O. Failed TCP streams signal reset instead of clean EOF.
			for _, stream := range []io.ReadWriteCloser{left, right} {
				if bridgeCtx.Err() != nil {
					abortTCP(stream)
				}
				if c, ok := stream.(deadlineReader); ok {
					_ = c.SetReadDeadline(time.Now())
				}
				if c, ok := stream.(deadlineWriter); ok {
					_ = c.SetWriteDeadline(time.Now())
				}
			}
			_ = left.Close()
			_ = right.Close()
		})
	}
	stop := context.AfterFunc(bridgeCtx, closeBoth)
	defer func() { stop(); closeBoth() }()
	if err := ctx.Err(); err != nil {
		return CopyStats{}, err
	}
	// Two copy events and up to two receive/send events each. Every producer can
	// publish its terminal result even while cancellation is closing the streams.
	results := make(chan bridgeEvent, 6)
	copyOne := func(direction int, dst, src io.ReadWriteCloser) {
		writer := &countingWriter{dst: dst, metrics: metrics, direction: direction}
		n, err := io.CopyBuffer(writer, src, make([]byte, 32*1024))
		if err == nil {
			if closer, ok := dst.(closeWriter); ok {
				err = closer.CloseWrite()
			} else {
				err = ErrHalfCloseUnsupported
			}
		}
		if err != nil {
			err = fmt.Errorf("forward: copy direction %d: %w", direction, err)
		}
		results <- bridgeEvent{kind: 0, direction: direction, bytes: uint64(n), err: err}
		if peer, ok := src.(completionStream); ok {
			// Start at directional EOF, even if the opposite copy is still idle.
			if err == nil {
				err = peer.awaitCompletion()
			}
			results <- bridgeEvent{kind: 1, err: err}
		}
	}
	go copyOne(0, right, left)
	go copyOne(1, left, right)
	abort := func(cause error) {
		if ctx.Err() == nil {
			for _, stream := range []io.ReadWriteCloser{left, right} {
				if closer, ok := stream.(interface{ CloseWithError(error) error }); ok {
					_ = closer.CloseWithError(cause)
				}
			}
		}
		cancel()
	}
	var peers []completionStream
	for _, stream := range []io.ReadWriteCloser{left, right} {
		if peer, ok := stream.(completionStream); ok {
			peers = append(peers, peer)
		}
	}
	copies, reads, writes := 2, len(peers), 0
	sending := false
	var failure error
	stats := CopyStats{}
	for copies > 0 || reads > 0 || writes > 0 {
		result := <-results
		switch result.kind {
		case 0:
			copies--
			if result.direction == 0 {
				stats.LeftToRight = result.bytes
			} else {
				stats.RightToLeft = result.bytes
			}
		case 1:
			reads--
		case 2:
			writes--
		}
		if result.err != nil && failure == nil {
			failure = result.err
			abort(failure)
		}
		if copies == 0 && failure == nil && !sending {
			sending = true
			writes = len(peers)
			for _, peer := range peers {
				// Receivers already run after EOF. Concurrent send/receive also works
				// when a negotiated window cannot hold a whole control record.
				go func(peer completionStream) { results <- bridgeEvent{kind: 2, err: peer.sendCompletion()} }(peer)
			}
		}
	}
	if err := ctx.Err(); err != nil {
		return stats, err
	}
	if failure != nil {
		return stats, failure
	}
	for _, peer := range peers {
		peer.finishCompletion()
	}
	return stats, nil
}

type countingWriter struct {
	dst       io.Writer
	metrics   *counters
	direction int
}

func (w *countingWriter) Write(data []byte) (int, error) {
	n, err := w.dst.Write(data)
	if n > 0 && n <= len(data) && w.metrics != nil {
		w.metrics.addBytes(w.direction, uint64(n))
	}
	return n, err
}
