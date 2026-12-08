package observability

import (
	"context"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/fabric/fabric-runtime/pkg/runtime/core"
)

func healthPropertyWait(t *testing.T, done <-chan struct{}, what string) {
	t.Helper()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatalf("timed out waiting for %s", what)
	}
}

func healthPropertyFixed(name string, status core.HealthStatus) HealthCheckFn {
	return NewHealthCheckFn(name, func(context.Context) core.HealthStatus { return status })
}

func healthPropertyAssert(t *testing.T, hr *HealthRegistry, want map[string]core.HealthStatus) {
	t.Helper()
	worst := core.HealthOK
	if len(want) == 0 {
		worst = core.HealthDegraded
	}
	got := hr.StatusDetails()
	if len(got) != len(want) {
		t.Fatalf("details=%v, want %v", got, want)
	}
	for name, status := range want {
		if actual, ok := got[name]; !ok || actual != status {
			t.Fatalf("check %q=%v (present=%v), want %v; details=%v", name, actual, ok, status, got)
		}
		if status > worst {
			worst = status
		}
	}
	if actual := hr.Status(); actual != worst {
		t.Fatalf("aggregate=%v, want %v for %v", actual, worst, want)
	}
}

func TestHealthPropertiesRegistrationIsNotAnObservation(t *testing.T) {
	hr := NewHealthRegistry(time.Hour)
	healthPropertyAssert(t, hr, map[string]core.HealthStatus{})
	var calls int
	hr.Register(NewHealthCheckFn("probe", func(context.Context) core.HealthStatus {
		calls++
		return core.HealthOK
	}))
	healthPropertyAssert(t, hr, map[string]core.HealthStatus{"probe": core.HealthDegraded})
	if calls != 0 {
		t.Fatal("registration executed the probe")
	}
	hr.runAllChecks(context.Background())
	healthPropertyAssert(t, hr, map[string]core.HealthStatus{"probe": core.HealthOK})
	if calls != 1 {
		t.Fatalf("probe calls=%d, want 1", calls)
	}
	snapshot := hr.StatusDetails()
	snapshot["probe"] = core.HealthCritical
	snapshot["invented"] = core.HealthOK
	delete(snapshot, "probe")
	healthPropertyAssert(t, hr, map[string]core.HealthStatus{"probe": core.HealthOK})
	hr.Register(healthPropertyFixed("probe", core.HealthOK))
	healthPropertyAssert(t, hr, map[string]core.HealthStatus{"probe": core.HealthDegraded})
	hr.Stop()
}

func TestHealthPropertiesAggregateMatrix(t *testing.T) {
	for count, combinations := 0, 1; count <= 4; count, combinations = count+1, combinations*3 {
		for code := 0; code < combinations; code++ {
			hr := NewHealthRegistry(time.Hour)
			want := make(map[string]core.HealthStatus, count)
			unobserved := make(map[string]core.HealthStatus, count)
			value := code
			for i := 0; i < count; i++ {
				name := strconv.Itoa(i)
				status := core.HealthStatus(value % 3)
				value /= 3
				hr.Register(healthPropertyFixed(name, status))
				want[name] = status
				unobserved[name] = core.HealthDegraded
			}
			healthPropertyAssert(t, hr, unobserved)
			hr.runAllChecks(context.Background())
			healthPropertyAssert(t, hr, want)
			hr.Stop()
		}
	}
}

func TestHealthPropertiesFailureNormalizationAndRecovery(t *testing.T) {
	checks := []HealthCheck{
		healthPropertyFixed("negative", core.HealthStatus(-1)),
		healthPropertyFixed("unknown", core.HealthStatus(3)),
		healthPropertyFixed("max", core.HealthStatus(127)),
		NewHealthCheckFn("panic", func(context.Context) core.HealthStatus { panic("probe failed") }),
		NewHealthCheckFn("nil-function", nil),
	}
	hr := NewHealthRegistry(time.Hour)
	want := make(map[string]core.HealthStatus, len(checks))
	for _, check := range checks {
		hr.Register(check)
		want[check.Name()] = core.HealthCritical
	}
	hr.runAllChecks(context.Background())
	healthPropertyAssert(t, hr, want)
	for name := range want {
		hr.Register(healthPropertyFixed(name, core.HealthOK))
		want[name] = core.HealthDegraded
	}
	healthPropertyAssert(t, hr, want)
	hr.runAllChecks(context.Background())
	for name := range want {
		want[name] = core.HealthOK
	}
	healthPropertyAssert(t, hr, want)
	hr.Stop()

	current := core.HealthCritical
	recovery := NewHealthRegistry(time.Hour)
	recovery.Register(NewHealthCheckFn("recovering", func(context.Context) core.HealthStatus { return current }))
	for _, status := range []core.HealthStatus{core.HealthCritical, core.HealthDegraded, core.HealthOK} {
		current = status
		recovery.runAllChecks(context.Background())
		healthPropertyAssert(t, recovery, map[string]core.HealthStatus{"recovering": status})
	}
	recovery.Stop()
}

func TestHealthPropertiesCheckContexts(t *testing.T) {
	t.Run("distinct-canceled-after-return", func(t *testing.T) {
		hr := NewHealthRegistry(time.Hour)
		var contexts []context.Context
		for i := 0; i < 3; i++ {
			hr.Register(NewHealthCheckFn(strconv.Itoa(i), func(ctx context.Context) core.HealthStatus {
				if _, ok := ctx.Deadline(); !ok {
					t.Error("probe has no deadline")
				}
				contexts = append(contexts, ctx)
				return core.HealthOK
			}))
		}
		hr.runAllChecks(context.Background())
		if len(contexts) != 3 {
			t.Fatalf("observed %d contexts, want 3", len(contexts))
		}
		for i, ctx := range contexts {
			if ctx.Err() != context.Canceled {
				t.Fatalf("context %d not canceled after return: %v", i, ctx.Err())
			}
			for _, other := range contexts[:i] {
				if ctx == other {
					t.Fatal("different probes shared a context")
				}
			}
		}
		hr.Stop()
	})
	t.Run("deadline-does-not-bless-OK", func(t *testing.T) {
		hr := NewHealthRegistry(20 * time.Millisecond)
		var err error
		hr.Register(NewHealthCheckFn("probe", func(ctx context.Context) core.HealthStatus {
			<-ctx.Done()
			err = ctx.Err()
			return core.HealthOK
		}))
		hr.runAllChecks(context.Background())
		if err != context.DeadlineExceeded {
			t.Fatalf("probe cancellation=%v, want deadline exceeded", err)
		}
		healthPropertyAssert(t, hr, map[string]core.HealthStatus{"probe": core.HealthDegraded})
		hr.Stop()
	})
	t.Run("parent-cancellation", func(t *testing.T) {
		hr := NewHealthRegistry(time.Hour)
		entered := make(chan struct{})
		finished := make(chan struct{})
		parent, cancel := context.WithCancel(context.Background())
		defer cancel()
		hr.Register(NewHealthCheckFn("probe", func(ctx context.Context) core.HealthStatus {
			close(entered)
			<-ctx.Done()
			return core.HealthOK
		}))
		go func() {
			defer close(finished)
			hr.runAllChecks(parent)
		}()
		healthPropertyWait(t, entered, "probe entry")
		cancel()
		healthPropertyWait(t, finished, "canceled sweep")
		healthPropertyAssert(t, hr, map[string]core.HealthStatus{"probe": core.HealthDegraded})
		hr.Stop()
	})
}

func TestHealthPropertiesConcurrentStartStopOwnsOneRunner(t *testing.T) {
	hr := NewHealthRegistry(time.Hour)
	var calls, active, peak atomic.Int32
	entered := make(chan struct{})
	var enterOnce sync.Once
	hr.Register(NewHealthCheckFn("probe", func(ctx context.Context) core.HealthStatus {
		calls.Add(1)
		n := active.Add(1)
		defer active.Add(-1)
		for previous := peak.Load(); n > previous; previous = peak.Load() {
			if peak.CompareAndSwap(previous, n) {
				break
			}
		}
		enterOnce.Do(func() { close(entered) })
		<-ctx.Done()
		return core.HealthOK
	}))
	t.Cleanup(hr.Stop)
	var workers sync.WaitGroup
	for i := 0; i < 32; i++ {
		workers.Add(1)
		go func() {
			defer workers.Done()
			hr.Start()
		}()
	}
	started := make(chan struct{})
	go func() {
		workers.Wait()
		close(started)
	}()
	healthPropertyWait(t, started, "concurrent starts")
	healthPropertyWait(t, entered, "immediate initial probe")
	if calls.Load() != 1 || active.Load() != 1 || peak.Load() != 1 {
		t.Fatalf("duplicate runner: calls=%d, active=%d, peak=%d", calls.Load(), active.Load(), peak.Load())
	}
	for i := 0; i < 32; i++ {
		workers.Add(1)
		go func() {
			defer workers.Done()
			hr.Stop()
			select {
			case <-hr.done:
			default:
				t.Error("cooperative probe was not joined before Stop returned")
			}
		}()
	}
	stopped := make(chan struct{})
	go func() {
		workers.Wait()
		close(stopped)
	}()
	healthPropertyWait(t, stopped, "concurrent stops")
	healthPropertyWait(t, hr.done, "runner join")
	if active.Load() != 0 {
		t.Fatalf("cooperative probe still active after join: %d", active.Load())
	}
	hr.Start()
	hr.Stop()
	if calls.Load() != 1 {
		t.Fatalf("terminal Stop allowed a restart: calls=%d", calls.Load())
	}
	healthPropertyAssert(t, hr, map[string]core.HealthStatus{"probe": core.HealthDegraded})
}

func TestHealthPropertiesRegisterDuringSweep(t *testing.T) {
	for _, replacement := range []bool{false, true} {
		t.Run(strconv.FormatBool(replacement), func(t *testing.T) {
			hr := NewHealthRegistry(time.Hour)
			entered, release, finished := make(chan struct{}), make(chan struct{}), make(chan struct{})
			var enterOnce, releaseOnce sync.Once
			hr.Register(NewHealthCheckFn("old", func(context.Context) core.HealthStatus {
				enterOnce.Do(func() { close(entered) })
				<-release
				return core.HealthOK
			}))
			t.Cleanup(func() {
				releaseOnce.Do(func() { close(release) })
				healthPropertyWait(t, finished, "released sweep")
				hr.Stop()
			})
			go func() {
				defer close(finished)
				hr.runAllChecks(context.Background())
			}()
			healthPropertyWait(t, entered, "old probe entry")
			name := "new"
			if replacement {
				name = "old"
			}
			hr.Register(healthPropertyFixed(name, core.HealthCritical))
			if hr.StatusDetails()[name] != core.HealthDegraded {
				t.Fatal("new registration was treated as observed")
			}
			releaseOnce.Do(func() { close(release) })
			healthPropertyWait(t, finished, "old sweep completion")
			want := map[string]core.HealthStatus{"old": core.HealthOK}
			want[name] = core.HealthDegraded
			healthPropertyAssert(t, hr, want)
			hr.runAllChecks(context.Background())
			want[name] = core.HealthCritical
			healthPropertyAssert(t, hr, want)
		})
	}
}

func TestHealthPropertiesOverdueProbeAndBoundedStop(t *testing.T) {
	hr := NewHealthRegistry(time.Hour)
	var calls atomic.Int32
	entered := make(chan context.Context, 1)
	release := make(chan struct{})
	var releaseOnce sync.Once
	hr.Register(NewHealthCheckFn("probe", func(ctx context.Context) core.HealthStatus {
		if calls.Add(1) == 1 {
			return core.HealthOK
		}
		entered <- ctx
		<-release // Deliberately ignore cancellation until the test releases it.
		return core.HealthOK
	}))
	t.Cleanup(func() {
		releaseOnce.Do(func() { close(release) })
		hr.Stop()
		healthPropertyWait(t, hr.done, "released noncooperative runner")
	})
	hr.runAllChecks(context.Background())
	healthPropertyAssert(t, hr, map[string]core.HealthStatus{"probe": core.HealthOK})
	hr.interval = 20 * time.Millisecond // No runner exists yet; only the second observation needs a short deadline.
	hr.Start()
	var checkCtx context.Context
	select {
	case checkCtx = <-entered:
	case <-time.After(5 * time.Second):
		t.Fatal("initial runner sweep did not enter the probe")
	}
	healthPropertyWait(t, checkCtx.Done(), "probe deadline")
	if checkCtx.Err() != context.DeadlineExceeded {
		t.Fatalf("probe context=%v, want deadline exceeded", checkCtx.Err())
	}
	healthPropertyAssert(t, hr, map[string]core.HealthStatus{"probe": core.HealthDegraded})
	stopped := make(chan struct{})
	go func() {
		hr.Stop()
		close(stopped)
	}()
	select {
	case <-stopped:
	case <-time.After(healthStopTimeout + 2*time.Second):
		t.Fatal("Stop waited indefinitely for a noncooperative probe")
	}
	select {
	case <-hr.done:
		t.Fatal("runner reported joined while its probe was still blocked")
	default:
	}
	for i := 0; i < 32; i++ {
		hr.Start()
	}
	if calls.Load() != 2 {
		t.Fatalf("overdue probe spawned replacement work: calls=%d", calls.Load())
	}
	releaseOnce.Do(func() { close(release) })
	healthPropertyWait(t, hr.done, "late probe return")
	hr.Stop()
	healthPropertyAssert(t, hr, map[string]core.HealthStatus{"probe": core.HealthDegraded})
}

func TestHealthPropertiesConcurrentRegistrationAndSnapshots(t *testing.T) {
	hr := NewHealthRegistry(time.Hour)
	t.Cleanup(hr.Stop)
	var workers sync.WaitGroup
	for worker := 0; worker < 16; worker++ {
		workers.Add(1)
		go func() {
			defer workers.Done()
			for i := 0; i < 64; i++ {
				hr.Register(healthPropertyFixed(strconv.Itoa((worker+i)%8), core.HealthStatus(i%3)))
				hr.Start()
				if status := hr.Status(); status < core.HealthOK || status > core.HealthCritical {
					t.Errorf("invalid aggregate: %v", status)
				}
				snapshot := hr.StatusDetails()
				if len(snapshot) > 8 {
					t.Errorf("unexpected registrations: %d", len(snapshot))
				}
				snapshot["private"] = core.HealthStatus(-1)
				if i == 32 {
					hr.Stop()
				}
			}
		}()
	}
	finished := make(chan struct{})
	go func() {
		workers.Wait()
		close(finished)
	}()
	healthPropertyWait(t, finished, "registration/read/start/stop races")
	hr.Stop()
	healthPropertyWait(t, hr.done, "final runner join")
	for name, status := range hr.StatusDetails() {
		if name == "private" || status == core.HealthOK || status < core.HealthOK || status > core.HealthCritical {
			t.Fatalf("snapshot alias or post-stop OK: %q=%v", name, status)
		}
	}
}

func TestHealthPropertiesStopBeforeStartIsTerminal(t *testing.T) {
	hr := NewHealthRegistry(time.Hour)
	var calls atomic.Int32
	hr.Register(NewHealthCheckFn("probe", func(context.Context) core.HealthStatus {
		calls.Add(1)
		return core.HealthOK
	}))
	hr.Stop()
	var workers sync.WaitGroup
	for i := 0; i < 32; i++ {
		workers.Add(1)
		go func() {
			defer workers.Done()
			hr.Start()
			hr.Stop()
		}()
	}
	finished := make(chan struct{})
	go func() {
		workers.Wait()
		close(finished)
	}()
	healthPropertyWait(t, finished, "starts and stops after pre-start Stop")
	healthPropertyWait(t, hr.done, "pre-start Stop completion")
	if calls.Load() != 0 {
		t.Fatalf("stopped registry executed %d probes", calls.Load())
	}
	healthPropertyAssert(t, hr, map[string]core.HealthStatus{"probe": core.HealthDegraded})
}

func FuzzHealthPropertiesObservationState(f *testing.F) {
	f.Add([]byte{0, 1, 4, 1, 3, 1})
	f.Add([]byte{0, 1, 64, 1, 128, 1, 3, 0, 1})
	f.Add([]byte{3, 0, 1, 2, 255})
	f.Fuzz(func(t *testing.T, operations []byte) {
		if len(operations) > 128 {
			operations = operations[:128]
		}
		hr := NewHealthRegistry(time.Hour)
		defer hr.Stop()
		returns := make(map[string]core.HealthStatus)
		observations := make(map[string]core.HealthStatus)
		stopped := false
		for _, operation := range operations {
			switch operation & 3 {
			case 0:
				name := strconv.Itoa(int((operation >> 2) & 7))
				status := []core.HealthStatus{core.HealthOK, core.HealthDegraded, core.HealthCritical, -1, 3}[int(operation>>5)%5]
				returns[name] = status
				observations[name] = core.HealthDegraded
				hr.Register(healthPropertyFixed(name, status))
			case 1:
				hr.runAllChecks(context.Background())
				if !stopped {
					for name, status := range returns {
						if status < core.HealthOK || status > core.HealthCritical {
							status = core.HealthCritical
						}
						observations[name] = status
					}
				}
			case 2:
				for name := range hr.StatusDetails() {
					snapshot := hr.StatusDetails()
					delete(snapshot, name)
					snapshot["private"] = core.HealthStatus(-1)
				}
			case 3:
				hr.Stop()
				hr.Start()
				stopped = true
				for name, status := range observations {
					if status == core.HealthOK {
						observations[name] = core.HealthDegraded
					}
				}
			}
			healthPropertyAssert(t, hr, observations)
		}
	})
}
