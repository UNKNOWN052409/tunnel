package tunnel

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func sessionPropertyManager(t *testing.T, opts ...SessionManagerOption) *SessionManager {
	t.Helper()
	sm := NewSessionManager(opts...)
	t.Cleanup(sm.StopReaper)
	return sm
}

func sessionPropertyCreate(t *testing.T, sm *SessionManager, tunnelID TunnelID) *sessionState {
	t.Helper()
	id, err := sm.CreateSession(tunnelID, "property-peer")
	if err != nil {
		t.Fatal(err)
	}
	snapshot, ok := sm.GetSession(id)
	if !ok {
		t.Fatal("new session is missing")
	}
	return snapshot
}

func sessionPropertyRun(t *testing.T, fn func() error) {
	t.Helper()
	done := make(chan error, 1)
	go func() { done <- fn() }()
	timer := time.NewTimer(5 * time.Second)
	defer timer.Stop()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-timer.C:
		t.Fatal("session operation did not complete; possible callback deadlock")
	}
}

func sessionPropertySignaled(done <-chan struct{}) bool {
	select {
	case <-done:
		return true
	default:
		return false
	}
}

func TestSessionManagerCreatedCallbackCanReenter(t *testing.T) {
	sm := sessionPropertyManager(t)
	tunnelID := TunnelID("created-reentrant")
	var callbackID, nestedID SessionID
	var lifetime chan struct{}
	var callbackErr error
	sm.OnSessionCreated(func(id SessionID) {
		callbackID = id
		snapshot, ok := sm.GetSession(id)
		if !ok || sm.SessionCount() != 1 || len(sm.ListSessions(tunnelID)) != 1 {
			callbackErr = fmt.Errorf("creation callback cannot observe its session")
			return
		}
		lifetime = snapshot.stopCh
		if lifetime == nil || sessionPropertySignaled(lifetime) {
			callbackErr = fmt.Errorf("creation callback observed an ended lifetime")
			return
		}
		sm.OnSessionCreated(nil)
		if err := sm.UpdateSessionState(id, SessionStateActive); err != nil {
			callbackErr = err
			return
		}
		nestedID, callbackErr = sm.CreateSession(tunnelID, "nested-peer")
		if callbackErr == nil {
			callbackErr = sm.CloseSession(id)
		}
	})

	var id SessionID
	sessionPropertyRun(t, func() error {
		var err error
		id, err = sm.CreateSession(tunnelID, "outer-peer")
		if err != nil {
			return err
		}
		return callbackErr
	})
	if callbackID != id || nestedID == "" || nestedID == id {
		t.Fatalf("callback IDs: outer=%q callback=%q nested=%q", id, callbackID, nestedID)
	}
	if !sessionPropertySignaled(lifetime) {
		t.Fatal("closing the session from its creation callback did not signal its lifetime")
	}
	ids := sm.ListSessions(tunnelID)
	if len(ids) != 1 || ids[0] != nestedID || sm.SessionCount() != 1 {
		t.Fatalf("reentrant creation was lost: %v", ids)
	}
}

func TestSessionManagerClosedCallbacksCanReenter(t *testing.T) {
	for _, removal := range []struct {
		name  string
		count int
	}{
		{"single", 1},
		{"tunnel", 3},
		{"absolute expiry", 3},
		{"idle expiry", 3},
	} {
		t.Run(removal.name, func(t *testing.T) {
			sm := sessionPropertyManager(t, WithIdleTimeout(time.Hour))
			sm.StopReaper()
			tunnelID := TunnelID("closed-reentrant")
			originals := make(map[SessionID]*sessionState)
			var firstID SessionID
			for i := 0; i < removal.count; i++ {
				snapshot := sessionPropertyCreate(t, sm, tunnelID)
				originals[snapshot.id] = snapshot
				firstID = snapshot.id
			}
			sm.mu.Lock()
			for id := range originals {
				switch removal.name {
				case "absolute expiry":
					sm.sessions[id].expiresAt = time.Now().Add(-time.Hour)
				case "idle expiry":
					sm.sessions[id].lastActive = time.Now().Add(-2 * time.Hour)
				}
			}
			sm.mu.Unlock()

			var replacement SessionID
			var callbackErr error
			seen := make(map[SessionID]int)
			sm.OnSessionClosed(func(id SessionID) {
				seen[id]++
				if callbackErr != nil {
					return
				}
				if _, ok := originals[id]; !ok {
					callbackErr = fmt.Errorf("callback for unexpected session %q", id)
					return
				}
				for originalID, snapshot := range originals {
					if _, ok := sm.GetSession(originalID); ok || !sessionPropertySignaled(snapshot.stopCh) {
						callbackErr = fmt.Errorf("callback preceded removal or lifetime signal for %q", originalID)
						return
					}
				}
				if err := sm.CloseSession(id); !errors.Is(err, ErrSessionClosed) {
					callbackErr = fmt.Errorf("reentrant duplicate close: %v", err)
					return
				}
				if replacement == "" {
					// A batch must retain its captured callback for every removed ID.
					sm.OnSessionClosed(nil)
					replacement, callbackErr = sm.CreateSession(tunnelID, "replacement-peer")
				}
			})

			sessionPropertyRun(t, func() error {
				switch removal.name {
				case "single":
					if err := sm.CloseSession(firstID); err != nil {
						return err
					}
				case "tunnel":
					if ids := sm.CloseTunnelSessions(tunnelID); len(ids) != len(originals) {
						return fmt.Errorf("closed %d sessions, want %d", len(ids), len(originals))
					}
				default:
					sm.sweepExpired()
				}
				return callbackErr
			})
			for id := range originals {
				if seen[id] != 1 {
					t.Fatalf("session %q received %d close callbacks", id, seen[id])
				}
			}
			ids := sm.ListSessions(tunnelID)
			if replacement == "" || len(ids) != 1 || ids[0] != replacement || sm.SessionCount() != 1 {
				t.Fatalf("callback-created session was lost: replacement=%q sessions=%v", replacement, ids)
			}
			live, ok := sm.GetSession(replacement)
			if !ok || sessionPropertySignaled(live.stopCh) {
				t.Fatal("callback-created replacement was prematurely closed")
			}
		})
	}
}

func TestSessionManagerSnapshotsIsolateAllMetadata(t *testing.T) {
	sm := sessionPropertyManager(t)
	snapshot := sessionPropertyCreate(t, sm, "snapshot")
	want := *snapshot
	untouched, ok := sm.GetSession(want.id)
	if !ok {
		t.Fatal("live session is missing")
	}
	if untouched == snapshot || untouched.stopCh != snapshot.stopCh {
		t.Fatal("GetSession must copy metadata while sharing the lifetime channel")
	}

	replacementDone := make(chan struct{})
	snapshot.id = "different-session"
	snapshot.tunnelID = "different-tunnel"
	snapshot.state = SessionStateClosed
	snapshot.createdAt = snapshot.createdAt.Add(-time.Hour)
	snapshot.lastActive = snapshot.lastActive.Add(-time.Hour)
	snapshot.expiresAt = snapshot.expiresAt.Add(-time.Hour)
	snapshot.channelCount = maxChannelsPerSession
	snapshot.bytesIn = 100
	snapshot.bytesOut = 200
	snapshot.remotePeer = "different-peer"
	snapshot.stopCh = replacementDone
	fresh, ok := sm.GetSession(want.id)
	if !ok || *fresh != want {
		t.Fatalf("snapshot mutation changed the stored session: got %+v, want %+v", fresh, want)
	}
	if err := sm.UpdateSessionState(want.id, SessionStateActive); err != nil {
		t.Fatal(err)
	}
	sm.TouchSession(want.id)
	sm.RecordBytes(want.id, 7, 11)
	if err := sm.IncrementChannels(want.id); err != nil {
		t.Fatal(err)
	}
	fresh, ok = sm.GetSession(want.id)
	if !ok || fresh.state != SessionStateActive || fresh.bytesIn != 11 || fresh.bytesOut != 7 || fresh.channelCount != 1 {
		t.Fatalf("manager updates were not recorded: %+v", fresh)
	}
	if *untouched != want {
		t.Fatal("manager updates changed a previously returned snapshot")
	}
	if err := sm.CloseSession(want.id); err != nil {
		t.Fatal(err)
	}
	if !sessionPropertySignaled(untouched.stopCh) || sessionPropertySignaled(replacementDone) {
		t.Fatal("snapshot channel assignment changed the manager's lifetime signal")
	}
	if *untouched != want {
		t.Fatal("removal mutated a snapshot's metadata")
	}
	if absent, ok := sm.GetSession(want.id); ok || absent != nil {
		t.Fatalf("removed session returned a snapshot: %+v, %t", absent, ok)
	}
}

func TestSessionManagerConcurrentSnapshotsRemainIndependent(t *testing.T) {
	sm := sessionPropertyManager(t)
	original := sessionPropertyCreate(t, sm, "concurrent-snapshots")
	const workers, iterations = 8, 128
	sessionPropertyRun(t, func() error {
		start := make(chan struct{})
		errs := make(chan error, workers)
		var wg sync.WaitGroup
		for worker := 0; worker < workers; worker++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				<-start
				for i := 0; i < iterations; i++ {
					snapshot, ok := sm.GetSession(original.id)
					if !ok {
						errs <- fmt.Errorf("live session disappeared")
						return
					}
					snapshot.bytesIn = 999999
					snapshot.bytesOut = 999999
					snapshot.channelCount = maxChannelsPerSession
					snapshot.state = SessionStateClosed
					snapshot.lastActive = time.Time{}
					snapshot.remotePeer = "mutated snapshot"
					sm.RecordBytes(original.id, 2, 3)
					sm.TouchSession(original.id)
					if err := sm.UpdateSessionState(original.id, SessionStateActive); err != nil {
						errs <- err
						return
					}
					if err := sm.IncrementChannels(original.id); err != nil {
						errs <- err
						return
					}
					sm.DecrementChannels(original.id)
				}
			}()
		}
		close(start)
		wg.Wait()
		close(errs)
		for err := range errs {
			return err
		}
		return nil
	})
	fresh, ok := sm.GetSession(original.id)
	if !ok || fresh.bytesIn != workers*iterations*3 || fresh.bytesOut != workers*iterations*2 || fresh.channelCount != 0 || fresh.remotePeer != original.remotePeer {
		t.Fatalf("concurrent snapshot mutation corrupted metadata: %+v", fresh)
	}
	if original.bytesIn != 0 || original.bytesOut != 0 || original.state != SessionStateCreated {
		t.Fatal("concurrent manager updates mutated an earlier snapshot")
	}
	if sessionPropertySignaled(original.stopCh) {
		t.Fatal("metadata updates ended a live session")
	}
}

func TestSessionManagerParallelStopReaper(t *testing.T) {
	sm := sessionPropertyManager(t)
	live := sessionPropertyCreate(t, sm, "parallel-stop")
	sessionPropertyRun(t, func() error {
		start := make(chan struct{})
		var wg sync.WaitGroup
		for i := 0; i < 128; i++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				<-start
				for j := 0; j < 16; j++ {
					sm.StopReaper()
				}
			}()
		}
		close(start)
		wg.Wait()
		return nil
	})
	if !sessionPropertySignaled(sm.stopReaper) {
		t.Fatal("StopReaper did not signal shutdown")
	}
	if _, ok := sm.GetSession(live.id); !ok || sessionPropertySignaled(live.stopCh) {
		t.Fatal("stopping the reaper ended a live session")
	}
}

func TestSessionManagerRemovalSignalsExactlyOnceUnderContention(t *testing.T) {
	sm := sessionPropertyManager(t, WithIdleTimeout(0))
	sm.StopReaper()
	expired := sessionPropertyCreate(t, sm, "contended-removal")
	live := sessionPropertyCreate(t, sm, "unrelated-live")
	sm.mu.Lock()
	sm.sessions[expired.id].expiresAt = time.Now().Add(-time.Hour)
	sm.mu.Unlock()
	var calls int64
	const workers = 64
	errs := make(chan error, 3*workers)
	sm.OnSessionClosed(func(id SessionID) {
		atomic.AddInt64(&calls, 1)
		if id != expired.id || !sessionPropertySignaled(expired.stopCh) {
			errs <- fmt.Errorf("callback preceded the correct lifetime signal: %q", id)
		}
		if _, ok := sm.GetSession(id); ok {
			errs <- fmt.Errorf("callback observed a removed session")
		}
	})
	sessionPropertyRun(t, func() error {
		start := make(chan struct{})
		var wg sync.WaitGroup
		for i := 0; i < workers; i++ {
			wg.Add(1)
			go func(mode int) {
				defer wg.Done()
				<-start
				switch mode % 3 {
				case 0:
					if err := sm.CloseSession(expired.id); err != nil && !errors.Is(err, ErrSessionClosed) {
						errs <- err
					}
				case 1:
					sm.CloseTunnelSessions(expired.tunnelID)
				default:
					sm.sweepExpired()
				}
			}(i)
		}
		close(start)
		wg.Wait()
		close(errs)
		for err := range errs {
			return err
		}
		return nil
	})
	if got := atomic.LoadInt64(&calls); got != 1 {
		t.Fatalf("got %d close callbacks for one removal", got)
	}
	if !sessionPropertySignaled(expired.stopCh) || sessionPropertySignaled(live.stopCh) {
		t.Fatal("removal did not signal only the removed session")
	}
	if len(sm.ListSessions(expired.tunnelID)) != 0 || sm.SessionCount() != 1 {
		t.Fatal("removal left inconsistent session indexes")
	}
	if err := sm.CloseSession(expired.id); !errors.Is(err, ErrSessionClosed) {
		t.Fatalf("duplicate close: %v", err)
	}
	sm.sweepExpired()
	if got := atomic.LoadInt64(&calls); got != 1 {
		t.Fatalf("a later sweep repeated the close callback: %d", got)
	}
}

func TestSessionManagerDoesNotSignalLiveSessions(t *testing.T) {
	for _, idleTimeout := range []time.Duration{0, time.Hour} {
		t.Run(idleTimeout.String(), func(t *testing.T) {
			sm := sessionPropertyManager(t, WithIdleTimeout(idleTimeout))
			live := sessionPropertyCreate(t, sm, "still-live")
			if live.stopCh == nil || sessionPropertySignaled(live.stopCh) {
				t.Fatal("new session lifetime is already ended")
			}
			if err := sm.UpdateSessionState(live.id, SessionStateActive); err != nil {
				t.Fatal(err)
			}
			sm.TouchSession(live.id)
			sm.RecordBytes(live.id, 3, 5)
			if err := sm.IncrementChannels(live.id); err != nil {
				t.Fatal(err)
			}
			sm.DecrementChannels(live.id)
			if idleTimeout == 0 {
				sm.mu.Lock()
				sm.sessions[live.id].lastActive = time.Now().Add(-48 * time.Hour)
				sm.mu.Unlock()
			}
			sm.sweepExpired()
			if err := sm.CloseSession("missing-session"); !errors.Is(err, ErrSessionClosed) {
				t.Fatalf("missing session close: %v", err)
			}
			if ids := sm.CloseTunnelSessions("different-tunnel"); len(ids) != 0 {
				t.Fatalf("closed unexpected sessions: %v", ids)
			}
			sm.StopReaper()
			if _, ok := sm.GetSession(live.id); !ok || sessionPropertySignaled(live.stopCh) {
				t.Fatal("non-removal operations ended a live session")
			}
		})
	}
}

func TestSessionManagerCallbackRegistrationConcurrentWithRemoval(t *testing.T) {
	sm := sessionPropertyManager(t, WithAbsoluteTimeout(-time.Hour))
	sm.StopReaper()
	const workers, iterations = 6, 64
	tunnelID := TunnelID("callback-registration")
	var creations, closures int64
	onCreated := func(SessionID) { atomic.AddInt64(&creations, 1) }
	onClosed := func(SessionID) { atomic.AddInt64(&closures, 1) }
	sessionPropertyRun(t, func() error {
		start := make(chan struct{})
		stopRegistration := make(chan struct{})
		registrationDone := make(chan struct{})
		go func() {
			defer close(registrationDone)
			<-start
			for {
				select {
				case <-stopRegistration:
					return
				default:
					sm.OnSessionCreated(onCreated)
					sm.OnSessionClosed(onClosed)
					sm.OnSessionCreated(nil)
					sm.OnSessionClosed(nil)
				}
			}
		}()
		errs := make(chan error, workers)
		var wg sync.WaitGroup
		for worker := 0; worker < workers; worker++ {
			wg.Add(1)
			go func(mode int) {
				defer wg.Done()
				<-start
				for i := 0; i < iterations; i++ {
					id, err := sm.CreateSession(tunnelID, "registration-peer")
					if err != nil {
						errs <- err
						return
					}
					switch mode % 3 {
					case 0:
						if err := sm.CloseSession(id); err != nil && !errors.Is(err, ErrSessionClosed) {
							errs <- err
							return
						}
					case 1:
						sm.CloseTunnelSessions(tunnelID)
					default:
						sm.sweepExpired()
					}
				}
			}(worker)
		}
		close(start)
		wg.Wait()
		close(stopRegistration)
		<-registrationDone
		close(errs)
		for err := range errs {
			return err
		}
		return nil
	})
	sm.CloseTunnelSessions(tunnelID)
	sm.OnSessionCreated(onCreated)
	sm.OnSessionClosed(onClosed)
	beforeCreated := atomic.LoadInt64(&creations)
	beforeClosed := atomic.LoadInt64(&closures)
	last := sessionPropertyCreate(t, sm, tunnelID)
	if err := sm.CloseSession(last.id); err != nil {
		t.Fatal(err)
	}
	if atomic.LoadInt64(&creations) != beforeCreated+1 || atomic.LoadInt64(&closures) != beforeClosed+1 {
		t.Fatal("callbacks were not usable after concurrent registration and removal")
	}
}

func TestSessionAuthenticatorCopiesCredentialMaps(t *testing.T) {
	ctx := context.Background()
	pskSecrets := map[string]string{"peer": "original-credential"}
	psk := NewPSKAuthenticatorMap(pskSecrets)
	pskSecrets["peer"] = "replacement-credential"
	delete(pskSecrets, "peer")
	if peer, err := psk.Authenticate(ctx, TunnelIdentity{PeerID: "peer", Credential: "original-credential"}); err != nil || peer != "peer" {
		t.Fatalf("PSK map mutation changed authentication: peer=%q err=%v", peer, err)
	}
	if _, err := psk.Authenticate(ctx, TunnelIdentity{PeerID: "peer", Credential: "replacement-credential"}); !errors.Is(err, ErrAuthenticationFailed) {
		t.Fatalf("PSK accepted a caller's replacement credential: %v", err)
	}
	tokens := map[string]string{"original-token": "original-peer"}
	tokenAuth := NewTokenAuthenticator(tokens)
	tokens["original-token"] = "replacement-peer"
	delete(tokens, "original-token")
	tokens["replacement-token"] = "replacement-peer"
	if peer, err := tokenAuth.Authenticate(ctx, TunnelIdentity{Credential: "original-token"}); err != nil || peer != "original-peer" {
		t.Fatalf("token map mutation changed authentication: peer=%q err=%v", peer, err)
	}
	if _, err := tokenAuth.Authenticate(ctx, TunnelIdentity{Credential: "replacement-token"}); !errors.Is(err, ErrAuthenticationFailed) {
		t.Fatalf("token authenticator accepted a caller's added credential: %v", err)
	}
}

func TestSessionAuthenticatorRejectsEmptyIdentityAndCredentials(t *testing.T) {
	for _, tc := range []struct {
		name     string
		auth     Authenticator
		identity TunnelIdentity
	}{
		{"empty shared PSK", NewPSKAuthenticator(""), TunnelIdentity{PeerID: "peer"}},
		{"empty mapped PSK", NewPSKAuthenticatorMap(map[string]string{"peer": ""}), TunnelIdentity{PeerID: "peer"}},
		{"unknown peer empty PSK", NewPSKAuthenticatorMap(nil), TunnelIdentity{PeerID: "unknown"}},
		{"empty PSK peer", NewPSKAuthenticator("credential"), TunnelIdentity{Credential: "credential"}},
		{"empty token", NewTokenAuthenticator(map[string]string{"": "peer"}), TunnelIdentity{}},
		{"empty token peer", NewTokenAuthenticator(map[string]string{"token": ""}), TunnelIdentity{Credential: "token"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if peer, err := tc.auth.Authenticate(context.Background(), tc.identity); peer != "" || !errors.Is(err, ErrAuthenticationFailed) {
				t.Fatalf("empty identity or credential authenticated: peer=%q err=%v", peer, err)
			}
		})
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	for _, auth := range []Authenticator{NewPSKAuthenticator("credential"), NewTokenAuthenticator(map[string]string{"credential": "peer"})} {
		if _, err := auth.Authenticate(ctx, TunnelIdentity{PeerID: "peer", Credential: "credential"}); !errors.Is(err, context.Canceled) {
			t.Fatalf("authentication ignored cancellation: %v", err)
		}
	}
}

func TestSessionNonceTrackerOwnsRecordedBytes(t *testing.T) {
	tracker := NewNonceTracker(2)
	input := []byte{1, 2, 3, 4}
	if tracker.IsSeen(input) {
		t.Fatal("new nonce was already seen")
	}
	input[0] = 9
	if !tracker.IsSeen([]byte{1, 2, 3, 4}) {
		t.Fatal("mutating the caller's nonce erased replay protection")
	}
	if tracker.IsSeen(input) {
		t.Fatal("mutating the caller's nonce changed the recorded nonce")
	}
	input[1] = 8
	if !tracker.IsSeen([]byte{9, 2, 3, 4}) {
		t.Fatal("the second recorded nonce retained the caller's backing array")
	}
	if tracker.IsSeen([]byte{5, 6, 7, 8}) {
		t.Fatal("new nonce was already seen")
	}
	if tracker.IsSeen([]byte{1, 2, 3, 4}) {
		t.Fatal("oldest nonce was not evicted at capacity")
	}
}
