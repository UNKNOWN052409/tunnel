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

type copyResult struct {
	direction int
	bytes     uint64
	err       error
}
type closeWriter interface{ CloseWrite() error }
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
	results := make(chan copyResult, 2)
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
		results <- copyResult{direction: direction, bytes: uint64(n), err: err}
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
	first := <-results
	if first.err != nil {
		abort(first.err)
	}
	second := <-results
	if first.err == nil && second.err != nil {
		abort(second.err)
	}
	stats := CopyStats{}
	for _, result := range []copyResult{first, second} {
		if result.direction == 0 {
			stats.LeftToRight = result.bytes
		} else {
			stats.RightToLeft = result.bytes
		}
	}
	if err := ctx.Err(); err != nil {
		return stats, err
	}
	if first.err != nil {
		return stats, first.err
	}
	return stats, second.err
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
