package tunnel

import (
	"bytes"
	"context"
	"errors"
	"io"
	"os"
	"sync/atomic"
	"testing"
	"time"
)

func managedMuxPair(t *testing.T) (*session, *multiplexer, *SessionManager) {
	t.Helper()
	a, b := newPipeConn()
	left, right := newMultiplexer(a, WithMultiplexerInitiator(true)), newMultiplexer(b, WithMultiplexerInitiator(false))
	manager := NewSessionManager()
	id, err := manager.CreateSession("live-test", "peer")
	if err != nil {
		t.Fatal(err)
	}
	_ = manager.UpdateSessionState(id, SessionStateActive)
	s := &session{id: id, tunnelID: "live-test", tunnel: &ClientTunnel{sessionMgr: manager}, mux: left, closeCh: make(chan struct{}), createdAt: time.Now()}
	s.bindSessionLifecycle(manager)
	left.Start()
	right.Start()
	t.Cleanup(func() { s.Close(); right.Close(); manager.StopReaper() })
	return s, right, manager
}

func TestSessionExpiryClosesActualMuxAndBlockedPeer(t *testing.T) {
	s, peer, manager := managedMuxPair(t)
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	_, err := s.OpenChannel(ctx)
	if err != nil {
		t.Fatal(err)
	}
	remote, err := peer.AcceptChannel(ctx)
	if err != nil {
		t.Fatal(err)
	}
	read := make(chan error, 1)
	go func() { _, e := remote.Read(make([]byte, 1)); read <- e }()
	manager.mu.Lock()
	manager.sessions[s.id].expiresAt = time.Now().Add(-time.Second)
	manager.mu.Unlock()
	manager.sweepExpired()
	select {
	case e := <-read:
		if e == nil {
			t.Fatal("expired session left peer readable")
		}
	case <-ctx.Done():
		t.Fatal("expiry removed bookkeeping but left network operation blocked")
	}
	if s.Health(context.Background()).Alive || atomic.LoadInt32(&s.mux.closed) == 0 {
		t.Fatal("expired live connection still healthy")
	}
}

func TestRealPayloadUpdatesSessionActivityAndDirectionalCounters(t *testing.T) {
	s, peer, manager := managedMuxPair(t)
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	local, err := s.OpenChannel(ctx)
	if err != nil {
		t.Fatal(err)
	}
	remote, err := peer.AcceptChannel(ctx)
	if err != nil {
		t.Fatal(err)
	}
	manager.mu.Lock()
	manager.sessions[s.id].lastActive = time.Now().Add(-time.Hour)
	manager.mu.Unlock()
	began := time.Now()
	request, response := []byte("request"), []byte("reply")
	writes := make(chan error, 1)
	go func() {
		_, e := local.Write(request)
		if e == nil {
			e = local.Flush()
		}
		writes <- e
	}()
	body := make([]byte, len(request))
	if _, err = io.ReadFull(remote, body); err != nil || !bytes.Equal(body, request) {
		t.Fatalf("request %q %v", body, err)
	}
	if err = <-writes; err != nil {
		t.Fatal(err)
	}
	go func() {
		_, e := remote.Write(response)
		if e == nil {
			e = remote.Flush()
		}
		writes <- e
	}()
	body = make([]byte, len(response))
	if _, err = io.ReadFull(local, body); err != nil || !bytes.Equal(body, response) {
		t.Fatalf("response %q %v", body, err)
	}
	if err = <-writes; err != nil {
		t.Fatal(err)
	}
	for {
		snapshot, ok := manager.GetSession(s.id)
		if ok && snapshot.bytesOut == uint64(len(request)) && snapshot.bytesIn == uint64(len(response)) && !snapshot.lastActive.Before(began) {
			break
		}
		select {
		case <-ctx.Done():
			t.Fatalf("actual payload absent from bookkeeping: %+v", snapshot)
		case <-time.After(time.Millisecond):
		}
	}
}

func TestSessionDeadlineAppliesToChannelsOpenedAfterSettingIt(t *testing.T) {
	s, _, _ := managedMuxPair(t)
	if err := s.SetDeadline(time.Now().Add(-time.Second)); err != nil {
		t.Fatal(err)
	}
	ch, err := s.OpenChannel(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if _, err = ch.Write([]byte{1}); !errors.Is(err, os.ErrDeadlineExceeded) {
		t.Fatalf("future channel write deadline: %v", err)
	}
	if _, err = ch.Read(make([]byte, 1)); !errors.Is(err, os.ErrDeadlineExceeded) {
		t.Fatalf("future channel read deadline: %v", err)
	}
}

func TestChannelBufferOptionNegotiatesActualWindowAndPriorityIsExplicit(t *testing.T) {
	s, peer, _ := managedMuxPair(t)
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	local, err := s.OpenChannel(ctx, WithChannelBufferSize(3))
	if err != nil {
		t.Fatal(err)
	}
	remote, err := peer.AcceptChannel(ctx)
	if err != nil {
		t.Fatal(err)
	}
	payload := []byte("three-byte window still streams all bytes")
	done := make(chan error, 1)
	go func() {
		_, e := remote.Write(payload)
		if e == nil {
			e = remote.Flush()
		}
		done <- e
	}()
	got := make([]byte, len(payload))
	if _, err = io.ReadFull(local, got); err != nil || !bytes.Equal(got, payload) {
		t.Fatalf("buffered transfer %q %v", got, err)
	}
	if err = <-done; err != nil {
		t.Fatal(err)
	}
	if _, err = s.OpenChannel(ctx, WithChannelBufferSize(defaultChannelBufferMax+1)); err == nil {
		t.Fatal("oversized buffer accepted")
	}
	if _, err = s.OpenChannel(ctx, WithChannelPriority(1)); err == nil {
		t.Fatal("unimplemented priority silently accepted")
	}
}
