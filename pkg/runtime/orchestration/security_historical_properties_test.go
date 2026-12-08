package orchestration

import (
	"errors"
	"fmt"
	"reflect"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// FCTR-067: changing workflow IDs must not reset a caller's rollback allowance.
// Interleaving independent callers also distinguishes a caller budget from one
// global budget. Only externally accepted operations are counted by the oracle.
func TestHistoricalRollbackCallerBudgetAcrossWorkflows(t *testing.T) {
	for limit := 1; limit <= 5; limit++ {
		for callerCount := 1; callerCount <= 4; callerCount++ {
			t.Run(fmt.Sprintf("limit=%d/callers=%d", limit, callerCount), func(t *testing.T) {
				cfg := DefaultSecurityConfig()
				cfg.MaxRollbacksPerCaller = limit
				cfg.MaxRollbacksPerWorkflow = 1
				cfg.RollbackRateWindow = time.Hour
				guard := NewExecutionGuard(cfg)
				accepted := make([]int, callerCount)
				for round := 0; round < limit+3; round++ {
					for slot := 0; slot < callerCount; slot++ {
						caller := (slot + round) % callerCount
						workflow := WorkflowID(fmt.Sprintf("fresh-%d-%d", caller, round))
						err := guard.RecordRollback(workflow, fmt.Sprintf("caller-%d", caller))
						if accepted[caller] < limit {
							if err != nil {
								t.Fatalf("independent caller %d lost allowance at %d: %v", caller, accepted[caller], err)
							}
							accepted[caller]++
						} else if !errors.Is(err, ErrExecutionNotPermitted) {
							t.Fatalf("new workflow bypassed caller %d limit %d: %v", caller, limit, err)
						}
					}
				}
				for caller, got := range accepted {
					if got != limit {
						t.Fatalf("caller %d: accepted=%d want=%d", caller, got, limit)
					}
				}
			})
		}
	}
}

// A denied operation performed no rollback and must not debit a different
// caller's workflow allowance. This extends FCTR-067 to rejection isolation.
func TestHistoricalRollbackRejectedCallerCannotConsumeWorkflowBudget(t *testing.T) {
	for callerLimit := 1; callerLimit <= 4; callerLimit++ {
		for workflowLimit := 1; workflowLimit <= 4; workflowLimit++ {
			t.Run(fmt.Sprintf("caller=%d/workflow=%d", callerLimit, workflowLimit), func(t *testing.T) {
				cfg := DefaultSecurityConfig()
				cfg.MaxRollbacksPerCaller = callerLimit
				cfg.MaxRollbacksPerWorkflow = workflowLimit
				cfg.RollbackRateWindow = time.Hour
				guard := NewExecutionGuard(cfg)
				for i := 0; i < callerLimit; i++ {
					if err := guard.RecordRollback(WorkflowID(fmt.Sprintf("warmup-%d", i)), "exhausted"); err != nil {
						t.Fatalf("exhaust caller allowance: %v", err)
					}
				}
				if err := guard.RecordRollback("untouched", "exhausted"); !errors.Is(err, ErrExecutionNotPermitted) {
					t.Fatalf("exhausted caller was not rejected: %v", err)
				}
				want := callerLimit
				if workflowLimit < want {
					want = workflowLimit
				}
				for i := 0; i < want; i++ {
					if err := guard.RecordRollback("untouched", "independent"); err != nil {
						t.Fatalf("rejected caller consumed independent admission %d/%d: %v", i+1, want, err)
					}
				}
				if err := guard.RecordRollback("untouched", "independent"); !errors.Is(err, ErrExecutionNotPermitted) {
					t.Fatalf("accepted more than the caller/workflow intersection permits: %v", err)
				}
			})
		}
	}
}

func TestHistoricalRollbackConcurrentCallerBudget(t *testing.T) {
	for limit := 1; limit <= 4; limit++ {
		t.Run(fmt.Sprintf("limit=%d", limit), func(t *testing.T) {
			cfg := DefaultSecurityConfig()
			cfg.MaxRollbacksPerCaller = limit
			cfg.MaxRollbacksPerWorkflow = 1
			cfg.RollbackRateWindow = time.Hour
			guard := NewExecutionGuard(cfg)
			var accepted [3]atomic.Int32
			const perCaller = 12
			unexpected := make(chan error, len(accepted)*perCaller)
			start := make(chan struct{})
			var workers sync.WaitGroup
			for caller := range accepted {
				for attempt := 0; attempt < perCaller; attempt++ {
					workers.Add(1)
					go func(caller, attempt int) {
						defer workers.Done()
						<-start
						err := guard.RecordRollback(WorkflowID(fmt.Sprintf("fresh-%d-%d", caller, attempt)), fmt.Sprintf("caller-%d", caller))
						if err == nil {
							accepted[caller].Add(1)
						} else if !errors.Is(err, ErrExecutionNotPermitted) {
							unexpected <- err
						}
					}(caller, attempt)
				}
			}
			close(start)
			workers.Wait()
			close(unexpected)
			for err := range unexpected {
				t.Errorf("unexpected rejection: %v", err)
			}
			for caller := range accepted {
				if got := accepted[caller].Load(); got != int32(limit) {
					t.Errorf("caller %d: concurrent admitted=%d want=%d", caller, got, limit)
				}
			}
		})
	}
}

// Rejection must preserve both budgets, even when the other window has expired.
// States are absent, live with capacity, live exhausted, and expired exhausted.
func TestHistoricalRollbackDeniedAdmissionPreservesState(t *testing.T) {
	for workflowState := 0; workflowState < 4; workflowState++ {
		for callerState := 0; callerState < 4; callerState++ {
			if workflowState != 2 && callerState != 2 {
				continue
			}
			t.Run(fmt.Sprintf("workflow=%d/caller=%d", workflowState, callerState), func(t *testing.T) {
				cfg := DefaultSecurityConfig()
				cfg.MaxRollbacksPerWorkflow = 2
				cfg.MaxRollbacksPerCaller = 2
				cfg.RollbackRateWindow = time.Hour
				guard := NewExecutionGuard(cfg)
				live := time.Now().Add(time.Hour)
				expired := live.Add(-2 * time.Hour)
				if workflowState != 0 {
					count, resetAt := 1, live
					if workflowState == 2 {
						count = 2
					} else if workflowState == 3 {
						count, resetAt = 9, expired
					}
					guard.rollbacks["subject"] = &workflowRollbackTracker{count: count, resetAt: resetAt}
				}
				if callerState != 0 {
					count, resetAt := 1, live
					if callerState == 2 {
						count = 2
					} else if callerState == 3 {
						count, resetAt = 9, expired
					}
					guard.callerRollbacks["subject-caller"] = &callerRollbackTracker{count: count, resetAt: resetAt}
				}
				beforeWorkflow, beforeCaller := historicalRollbackBudgetSnapshot(guard)
				for retry := 0; retry < 5; retry++ {
					if err := guard.RecordRollback("subject", "subject-caller"); !errors.Is(err, ErrExecutionNotPermitted) {
						t.Fatalf("exhausted budget admitted retry %d: %v", retry, err)
					}
					afterWorkflow, afterCaller := historicalRollbackBudgetSnapshot(guard)
					if !reflect.DeepEqual(beforeWorkflow, afterWorkflow) || !reflect.DeepEqual(beforeCaller, afterCaller) {
						t.Fatalf("denied retry %d changed rollback accounting: workflows=%v callers=%v", retry, afterWorkflow, afterCaller)
					}
				}
			})
		}
	}
}

// One expired window must not renew the other window's live allowance/deadline.
// Seed historical windows directly so this property needs no sleep or clock hook.
func TestHistoricalRollbackWindowExpiryIsIndependent(t *testing.T) {
	for _, windows := range []struct {
		name            string
		workflowExpired bool
		callerExpired   bool
	}{
		{"workflow-only", true, false},
		{"caller-only", false, true},
		{"both", true, true},
	} {
		t.Run(windows.name, func(t *testing.T) {
			cfg := DefaultSecurityConfig()
			cfg.MaxRollbacksPerWorkflow = 3
			cfg.MaxRollbacksPerCaller = 3
			cfg.RollbackRateWindow = time.Hour
			guard := NewExecutionGuard(cfg)
			live := time.Now().Add(2 * time.Hour)
			expired := live.Add(-3 * time.Hour)
			workflow := workflowRollbackTracker{count: 1, resetAt: live}
			caller := callerRollbackTracker{count: 1, resetAt: live}
			if windows.workflowExpired {
				workflow = workflowRollbackTracker{count: 99, resetAt: expired}
			}
			if windows.callerExpired {
				caller = callerRollbackTracker{count: 99, resetAt: expired}
			}
			guard.rollbacks["subject"] = &workflow
			guard.callerRollbacks["caller"] = &caller
			started := time.Now()
			if err := guard.RecordRollback("subject", "caller"); err != nil {
				t.Fatalf("expired history prevented available admission: %v", err)
			}
			finished := time.Now()
			workflows, callers := historicalRollbackBudgetSnapshot(guard)
			for _, window := range []struct {
				name    string
				expired bool
				count   int
				resetAt time.Time
			}{
				{"workflow", windows.workflowExpired, workflows["subject"].count, workflows["subject"].resetAt},
				{"caller", windows.callerExpired, callers["caller"].count, callers["caller"].resetAt},
			} {
				if window.expired {
					if window.count != 1 || window.resetAt.Before(started.Add(cfg.RollbackRateWindow)) || window.resetAt.After(finished.Add(cfg.RollbackRateWindow)) {
						t.Fatalf("%s expired window was not reset on admission: count=%d resetAt=%v", window.name, window.count, window.resetAt)
					}
				} else if window.count != 2 || !window.resetAt.Equal(live) {
					t.Fatalf("%s live window was renewed: count=%d resetAt=%v", window.name, window.count, window.resetAt)
				}
			}
			admissions := 2
			if windows.workflowExpired && windows.callerExpired {
				admissions = 3
			}
			for i := 1; i < admissions; i++ {
				if err := guard.RecordRollback("subject", "caller"); err != nil {
					t.Fatalf("independent windows lost admission %d/%d: %v", i+1, admissions, err)
				}
			}
			if err := guard.RecordRollback("subject", "caller"); !errors.Is(err, ErrExecutionNotPermitted) {
				t.Fatalf("renewed one window bypassed the other limit: %v", err)
			}
		})
	}
}

// Accepted operations form the ledger: contention may select any caller, but
// total admissions must reach the intersection and denied work cannot spend it.
func TestHistoricalRollbackConcurrentSharedWorkflowBudget(t *testing.T) {
	for workflowLimit := 1; workflowLimit <= 4; workflowLimit++ {
		for callerLimit := 1; callerLimit <= 3; callerLimit++ {
			t.Run(fmt.Sprintf("workflow=%d/caller=%d", workflowLimit, callerLimit), func(t *testing.T) {
				cfg := DefaultSecurityConfig()
				cfg.MaxRollbacksPerWorkflow = workflowLimit
				cfg.MaxRollbacksPerCaller = callerLimit
				cfg.RollbackRateWindow = time.Hour
				guard := NewExecutionGuard(cfg)
				var accepted [3]atomic.Int32
				const perCaller = 12
				unexpected := make(chan error, len(accepted)*perCaller)
				start := make(chan struct{})
				var workers sync.WaitGroup
				for caller := range accepted {
					for attempt := 0; attempt < perCaller; attempt++ {
						workers.Add(1)
						go func(caller int) {
							defer workers.Done()
							<-start
							err := guard.RecordRollback("shared", fmt.Sprintf("caller-%d", caller))
							if err == nil {
								accepted[caller].Add(1)
							} else if !errors.Is(err, ErrExecutionNotPermitted) {
								unexpected <- err
							}
						}(caller)
					}
				}
				close(start)
				workers.Wait()
				close(unexpected)
				for err := range unexpected {
					t.Errorf("unexpected rejection: %v", err)
				}
				workflows, callers := historicalRollbackBudgetSnapshot(guard)
				total := 0
				for caller := range accepted {
					got := int(accepted[caller].Load())
					total += got
					if got > callerLimit || callers[fmt.Sprintf("caller-%d", caller)].count != got {
						t.Fatalf("caller %d debits do not equal accepted work: accepted=%d tracker=%v", caller, got, callers)
					}
				}
				want := workflowLimit
				if capacity := len(accepted) * callerLimit; capacity < want {
					want = capacity
				}
				if total != want || workflows["shared"].count != total {
					t.Fatalf("shared workflow lost or invented capacity: admitted=%d want=%d tracker=%v", total, want, workflows)
				}
				for caller := range accepted {
					for i := int(accepted[caller].Load()); i < callerLimit; i++ {
						if err := guard.RecordRollback(WorkflowID(fmt.Sprintf("remaining-%d-%d", caller, i)), fmt.Sprintf("caller-%d", caller)); err != nil {
							t.Fatalf("shared workflow rejection consumed caller %d remaining admission %d: %v", caller, i, err)
						}
					}
					if err := guard.RecordRollback(WorkflowID(fmt.Sprintf("excess-%d", caller)), fmt.Sprintf("caller-%d", caller)); !errors.Is(err, ErrExecutionNotPermitted) {
						t.Fatalf("caller %d exceeded its accepted-work budget: %v", caller, err)
					}
				}
			})
		}
	}
}

func historicalRollbackBudgetSnapshot(guard *ExecutionGuard) (map[WorkflowID]workflowRollbackTracker, map[string]callerRollbackTracker) {
	guard.mu.RLock()
	defer guard.mu.RUnlock()
	workflows := make(map[WorkflowID]workflowRollbackTracker, len(guard.rollbacks))
	for id, tracker := range guard.rollbacks {
		workflows[id] = *tracker
	}
	callers := make(map[string]callerRollbackTracker, len(guard.callerRollbacks))
	for id, tracker := range guard.callerRollbacks {
		callers[id] = *tracker
	}
	return workflows, callers
}
