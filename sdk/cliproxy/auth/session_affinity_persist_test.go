package auth

import (
	"context"
	"net/http"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v8/internal/kvstore"
	cliproxyexecutor "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/executor"
)

type persistTestClock struct {
	mu  sync.Mutex
	now time.Time
}

func (c *persistTestClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *persistTestClock) Advance(d time.Duration) {
	c.mu.Lock()
	c.now = c.now.Add(d)
	c.mu.Unlock()
}

type countingKV struct {
	*kvstore.BoltStore
	sets int
}

func (c *countingKV) KVSet(ctx context.Context, key string, value []byte, opts kvstore.KVSetOptions) (bool, error) {
	c.sets++
	return c.BoltStore.KVSet(ctx, key, value, opts)
}

type persistHarness struct {
	t     *testing.T
	clock *persistTestClock
	kv    *countingKV
	sel   *SessionAffinitySelector
	first *Auth
	other *Auth
}

func newPersistHarness(t *testing.T) *persistHarness {
	t.Helper()
	clock := &persistTestClock{now: time.Date(2026, 12, 6, 0, 0, 0, 0, time.UTC)}
	store, errOpen := kvstore.OpenBoltStore(filepath.Join(t.TempDir(), "kv.db"), kvstore.WithNowFunc(clock.Now))
	if errOpen != nil {
		t.Fatalf("OpenBoltStore() error = %v", errOpen)
	}
	t.Cleanup(func() {
		if errClose := store.Close(); errClose != nil {
			t.Errorf("Close() error = %v", errClose)
		}
	})
	h := &persistHarness{
		t:     t,
		clock: clock,
		kv:    &countingKV{BoltStore: store},
		first: &Auth{ID: "claude-z", Provider: "claude", Status: StatusActive},
		other: &Auth{ID: "claude-a", Provider: "claude", Status: StatusActive},
	}
	h.restart()
	return h
}

// restart replaces the selector, as a hub restart does: memory is empty, the KV store remains.
func (h *persistHarness) restart() {
	if h.sel != nil {
		h.sel.Stop()
	}
	h.sel = NewSessionAffinitySelectorWithConfig(SessionAffinityConfig{Fallback: &FillFirstSelector{}, TTL: time.Hour})
	h.sel.persist.now = h.clock.Now
	h.sel.persist.client = func() (kvstore.KVClient, bool, error) { return h.kv, true, nil }
	h.t.Cleanup(h.sel.Stop)
}

// turn picks for session s1 and reports the outcome; FillFirst picks the first available auth
// whenever there is no binding.
func (h *persistHarness) turn(auths []*Auth, resultErr *Error) string {
	h.t.Helper()
	opts := cliproxyexecutor.Options{
		Headers:  http.Header{"X-Session-Id": []string{"s1"}},
		Metadata: map[string]any{},
	}
	picked, errPick := h.sel.Pick(context.Background(), "claude", "claude-opus-5-5", opts, auths)
	if errPick != nil || picked == nil {
		h.t.Fatalf("Pick() = (%v, %v)", picked, errPick)
	}
	h.sel.OnResult(Result{AuthID: picked.ID, Provider: "claude", Model: "claude-opus-5-5",
		Success: resultErr == nil, Error: resultErr, Options: opts})
	return picked.ID
}

func TestSessionAffinityBindingSurvivesRestart(t *testing.T) {
	h := newPersistHarness(t)
	if got := h.turn([]*Auth{h.first}, nil); got != h.first.ID {
		t.Fatalf("cold turn = %q, want %q", got, h.first.ID)
	}
	h.restart()
	h.clock.Advance(10 * time.Minute)
	// Without the stored binding FillFirst would choose claude-a.
	if got := h.turn([]*Auth{h.other, h.first}, nil); got != h.first.ID {
		t.Fatalf("turn after restart = %q, want the persisted %q", got, h.first.ID)
	}
}

func TestSessionAffinityPersistedBindingSlidesAndExpires(t *testing.T) {
	h := newPersistHarness(t)
	auths := []*Auth{h.other, h.first}
	h.turn([]*Auth{h.first}, nil)
	writes := h.kv.sets
	h.clock.Advance(5 * time.Minute)
	h.turn(auths, nil)
	if h.kv.sets != writes {
		t.Fatalf("KV writes after a turn inside a quarter TTL = %d, want %d (throttled)", h.kv.sets, writes)
	}
	// Past a quarter TTL the write is repeated, so the stored expiry slides with use.
	h.clock.Advance(50 * time.Minute)
	h.turn(auths, nil)
	if h.kv.sets != writes+1 {
		t.Fatalf("KV writes after 55 minutes = %d, want %d", h.kv.sets, writes+1)
	}
	h.clock.Advance(50 * time.Minute) // 105 min after the first write, 50 after the last
	h.restart()
	if got := h.turn(auths, nil); got != h.first.ID {
		t.Fatalf("turn after restart inside the refreshed TTL = %q, want %q", got, h.first.ID)
	}
	h.clock.Advance(2 * time.Hour)
	h.restart()
	if got := h.turn(auths, nil); got != h.other.ID {
		t.Fatalf("turn after restart past the TTL = %q, want a new binding on %q", got, h.other.ID)
	}
}

func TestSessionAffinityFailureForgetsPersistedBinding(t *testing.T) {
	h := newPersistHarness(t)
	h.turn([]*Auth{h.first}, nil)
	h.turn([]*Auth{h.first}, &Error{Code: ErrorCodeForceCooldown, HTTPStatus: http.StatusTooManyRequests})
	h.restart()
	if got := h.turn([]*Auth{h.other, h.first}, nil); got != h.other.ID {
		t.Fatalf("turn after a failed credential and a restart = %q, want a new binding on %q", got, h.other.ID)
	}
}

func TestSessionAffinityPersistedBindingIgnoresRemovedCredential(t *testing.T) {
	h := newPersistHarness(t)
	h.turn([]*Auth{h.first}, nil)
	h.restart()
	if got := h.turn([]*Auth{h.other}, nil); got != h.other.ID {
		t.Fatalf("turn after restart without the stored credential = %q, want %q", got, h.other.ID)
	}
}

// A turn inside the write throttle slides only the in-memory expiry. The stored
// binding must still be there for a restart until that later expiry.
func TestSessionAffinityPersistedBindingOutlivesThrottledTurns(t *testing.T) {
	h := newPersistHarness(t)
	auths := []*Auth{h.other, h.first}
	h.turn([]*Auth{h.first}, nil)
	h.clock.Advance(14 * time.Minute)
	h.turn(auths, nil) // throttled: memory now expires at 74 minutes, the store was written at 0
	h.clock.Advance(51 * time.Minute)
	h.restart()
	if got := h.turn(auths, nil); got != h.first.ID {
		t.Fatalf("turn after restart 51 minutes after the last use = %q, want %q", got, h.first.ID)
	}
}
