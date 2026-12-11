package orchestration

import (
	"context"
	"fmt"
	"testing"
	"time"
)

// HC-16: deriving from Background loses the caller's cancellation and deadline.
// These bounded properties use standard-library parents and explicit cancel
// calls. They do not sleep or require a timer to fire; the deadline grid checks
// deadline metadata even when a deadline is already expired.
func TestHistoricalContextWithDeadlineParentCancellation(t *testing.T) {
	for _, hours := range []int{1, 24, 72} {
		t.Run(fmt.Sprintf("execution_in_%dh", hours), func(t *testing.T) {
			parent, cancelParent := context.WithCancel(context.Background())
			defer cancelParent()
			child, cancelChild := ContextWithDeadline(parent, ExecutionContext{
				Deadline: time.Now().Add(time.Duration(hours) * time.Hour),
			})
			defer cancelChild()
			hc16RequireActive(t, child)

			cancelParent()
			hc16RequireCanceled(t, child)
		})
	}
}

func TestHistoricalContextWithDeadlineAlreadyCancelledParent(t *testing.T) {
	for _, hours := range []int{1, 24, 72} {
		t.Run(fmt.Sprintf("execution_in_%dh", hours), func(t *testing.T) {
			parent, cancelParent := context.WithCancel(context.Background())
			defer cancelParent()
			cancelParent()
			child, cancelChild := ContextWithDeadline(parent, ExecutionContext{
				Deadline: time.Now().Add(time.Duration(hours) * time.Hour),
			})
			defer cancelChild()

			hc16RequireCanceled(t, child)
		})
	}
}

func TestHistoricalContextWithDeadlineMinimumDeadline(t *testing.T) {
	// Enumerate all 11 parent choices x 10 execution choices. Offsets and case
	// names are deterministic; one shared anchor keeps equality and nanosecond
	// ordering exact without depending on how quickly a subtest is scheduled.
	base := time.Now()
	type deadlineCase struct {
		name        string
		deadline    time.Time
		hasDeadline bool
	}
	executionCases := []deadlineCase{{name: "zero_time", hasDeadline: true}}
	offsets := []time.Duration{
		-24 * time.Hour, -time.Hour, -time.Minute, -time.Nanosecond,
		0, time.Nanosecond, time.Minute, time.Hour, 24 * time.Hour,
	}
	for i, offset := range offsets {
		executionCases = append(executionCases, deadlineCase{
			name:        fmt.Sprintf("offset_%d", i),
			deadline:    base.Add(offset),
			hasDeadline: true,
		})
	}
	// A zero-valued deadline is an actual expired deadline, distinct from a
	// parent without any deadline.
	parentCases := append([]deadlineCase{{name: "no_deadline"}}, executionCases...)
	for _, parentCase := range parentCases {
		for _, executionCase := range executionCases {
			t.Run("parent_"+parentCase.name+"/execution_"+executionCase.name, func(t *testing.T) {
				var parent context.Context
				var cancelParent context.CancelFunc
				if parentCase.hasDeadline {
					parent, cancelParent = context.WithDeadline(context.Background(), parentCase.deadline)
				} else {
					parent, cancelParent = context.WithCancel(context.Background())
				}
				defer cancelParent()
				child, cancelChild := ContextWithDeadline(parent, ExecutionContext{
					Deadline: executionCase.deadline,
				})
				defer cancelChild()

				// Compute the oracle from the generated inputs, not from another
				// call to ContextWithDeadline or context.WithDeadline.
				want := executionCase.deadline
				if parentCase.hasDeadline && parentCase.deadline.Before(want) {
					want = parentCase.deadline
				}
				got, ok := child.Deadline()
				if !ok || !got.Equal(want) {
					t.Fatalf("HC-16: inherited deadline = (%v, %t), want %v; parent=%v hasDeadline=%t execution=%v",
						got, ok, want, parentCase.deadline, parentCase.hasDeadline, executionCase.deadline)
				}
			})
		}
	}
}

func TestHistoricalContextWithDeadlineChildCancellationIsolation(t *testing.T) {
	for _, tc := range []struct {
		name        string
		parentHours int
		execHours   int
	}{
		{name: "no_parent_deadline", execHours: 24},
		{name: "parent_earlier", parentHours: 24, execHours: 48},
		{name: "execution_earlier", parentHours: 48, execHours: 24},
		{name: "equal_deadlines", parentHours: 24, execHours: 24},
	} {
		t.Run(tc.name, func(t *testing.T) {
			base := time.Now()
			var parent context.Context
			var cancelParent context.CancelFunc
			if tc.parentHours == 0 {
				parent, cancelParent = context.WithCancel(context.Background())
			} else {
				parent, cancelParent = context.WithDeadline(context.Background(), base.Add(time.Duration(tc.parentHours)*time.Hour))
			}
			defer cancelParent()
			child, cancelChild := ContextWithDeadline(parent, ExecutionContext{
				Deadline: base.Add(time.Duration(tc.execHours) * time.Hour),
			})
			defer cancelChild()
			hc16RequireActive(t, parent)
			hc16RequireActive(t, child)

			cancelChild()
			hc16RequireCanceled(t, child)
			hc16RequireActive(t, parent)
		})
	}
}

func hc16RequireCanceled(t *testing.T, ctx context.Context) {
	t.Helper()
	// Standard-library parents propagate explicit cancellation before their
	// cancel call returns. A nonblocking observation catches detachment without
	// introducing timeout-dependent mutant failures or leaked waiter goroutines.
	select {
	case <-ctx.Done():
	default:
		t.Fatal("HC-16: Done remains open after explicit cancellation")
	}
	if got := ctx.Err(); got != context.Canceled {
		t.Fatalf("HC-16: Err = %v, want context.Canceled", got)
	}
}

func hc16RequireActive(t *testing.T, ctx context.Context) {
	t.Helper()
	if got := ctx.Err(); got != nil {
		t.Fatalf("HC-16: live context Err = %v, want nil", got)
	}
	select {
	case <-ctx.Done():
		t.Fatal("HC-16: live context Done is closed")
	default:
	}
}
