package auth

import (
	"context"
	"net/http"
	"sync"
	"testing"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v8/internal/kvstore"
	cliproxyexecutor "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/executor"
	sdktranslator "github.com/router-for-me/CLIProxyAPI/v8/sdk/translator"
)

func newMemoryOnlyAffinitySelector(fallback Selector, ttl time.Duration, rebindOn string) *SessionAffinitySelector {
	selector := NewSessionAffinitySelectorWithConfig(SessionAffinityConfig{Fallback: fallback, TTL: ttl, RebindOn: rebindOn})
	// Without a KV store only the in-memory bindings can keep a session in place.
	selector.persist.client = func() (kvstore.KVClient, bool, error) { return nil, false, nil }
	return selector
}

func adoptTestExplicitOptions() cliproxyexecutor.Options {
	return cliproxyexecutor.Options{
		Headers:  http.Header{"X-Session-Id": []string{"thread-1"}},
		Metadata: map[string]any{},
	}
}

func adoptTestLCPOptions(body string) cliproxyexecutor.Options {
	return cliproxyexecutor.Options{
		SourceFormat:    sdktranslator.FormatOpenAI,
		OriginalRequest: []byte(body),
		Metadata:        map[string]any{cliproxyexecutor.CallerScopeMetadataKey: "caller-a"},
	}
}

// A routing config reload replaces the selector. Live sessions, with or without a
// session header, must stay on the credential that holds their prompt cache.
func TestSessionAffinityReplacementSelectorKeepsBindings(t *testing.T) {
	auths := []*Auth{{ID: "auth-a"}, {ID: "auth-b"}}
	previous := newMemoryOnlyAffinitySelector(lastAuthSelector{}, time.Hour, SessionAffinityRebindOnAny)

	explicit, errExplicit := previous.Pick(context.Background(), "claude", "model", adoptTestExplicitOptions(), auths)
	if errExplicit != nil || explicit.ID != "auth-b" {
		t.Fatalf("explicit Pick() = (%v, %v), want auth-b", explicit, errExplicit)
	}
	lcp, errLCP := previous.Pick(context.Background(), "openai", "model",
		adoptTestLCPOptions(`{"messages":[{"role":"system","content":"stable"},{"role":"user","content":"first"}]}`), auths)
	if errLCP != nil || lcp.ID != "auth-b" {
		t.Fatalf("LCP Pick() = (%v, %v), want auth-b", lcp, errLCP)
	}

	// The replacement's fallback picks auth-a, so only adopted bindings lead to auth-b.
	replacement := newMemoryOnlyAffinitySelector(&FillFirstSelector{}, time.Hour, SessionAffinityRebindOnQuota)
	defer replacement.Stop()
	if !replacement.AdoptBindings(previous) {
		t.Fatal("AdoptBindings() = false, want true for equal TTLs")
	}
	previous.Stop()

	if got, errPick := replacement.Pick(context.Background(), "claude", "model", adoptTestExplicitOptions(), auths); errPick != nil || got.ID != "auth-b" {
		t.Fatalf("explicit Pick() after reload = (%v, %v), want auth-b", got, errPick)
	}
	grown := `{"messages":[{"role":"system","content":"stable"},{"role":"user","content":"first"},{"role":"assistant","content":"answer"},{"role":"user","content":"continue"}]}`
	if got, errPick := replacement.Pick(context.Background(), "openai", "model", adoptTestLCPOptions(grown), auths); errPick != nil || got.ID != "auth-b" {
		t.Fatalf("LCP Pick() after reload = (%v, %v), want auth-b", got, errPick)
	}
}

func TestSessionAffinityAdoptBindingsRequiresSameTTL(t *testing.T) {
	previous := newMemoryOnlyAffinitySelector(lastAuthSelector{}, time.Hour, SessionAffinityRebindOnAny)
	defer previous.Stop()
	replacement := newMemoryOnlyAffinitySelector(&FillFirstSelector{}, 2*time.Hour, SessionAffinityRebindOnAny)
	defer replacement.Stop()
	if replacement.AdoptBindings(previous) {
		t.Fatal("AdoptBindings() = true across different TTLs")
	}
	if previous.lifecycle.Load() != selectorActive {
		t.Fatal("a refused adoption must leave the previous selector owning its state")
	}
}

// A selector that was already stopped has a cache with no cleanup loop; adopting
// it would leave expired bindings in memory for good.
func TestSessionAffinityAdoptBindingsRefusesStoppedSelector(t *testing.T) {
	previous := newMemoryOnlyAffinitySelector(lastAuthSelector{}, time.Hour, SessionAffinityRebindOnAny)
	previous.Stop()
	replacement := newMemoryOnlyAffinitySelector(&FillFirstSelector{}, time.Hour, SessionAffinityRebindOnAny)
	defer replacement.Stop()
	if replacement.AdoptBindings(previous) {
		t.Fatal("AdoptBindings() adopted a stopped selector's cache")
	}
	if replacement.cache == previous.cache {
		t.Fatal("replacement serves from the stopped cache")
	}
}

// Stop racing a handoff must never stop the state the replacement adopted.
func TestSessionAffinityStopRacingAdoptBindings(t *testing.T) {
	for i := 0; i < 200; i++ {
		previous := newMemoryOnlyAffinitySelector(lastAuthSelector{}, time.Hour, SessionAffinityRebindOnAny)
		replacement := newMemoryOnlyAffinitySelector(&FillFirstSelector{}, time.Hour, SessionAffinityRebindOnAny)
		start := make(chan struct{})
		var wg sync.WaitGroup
		wg.Add(2)
		var adopted bool
		go func() { defer wg.Done(); <-start; adopted = replacement.AdoptBindings(previous) }()
		go func() { defer wg.Done(); <-start; previous.Stop() }()
		close(start)
		wg.Wait()
		if adopted {
			select {
			case <-replacement.cache.stopCh:
				t.Fatalf("iteration %d: the adopted cache was stopped by the old selector", i)
			default:
			}
		}
		replacement.Stop()
	}
}

// The adopted cache must consult the replacement's per-model "never" list.
func TestSessionAffinityAdoptBindingsUsesReplacementModelProtection(t *testing.T) {
	previous := newMemoryOnlyAffinitySelector(lastAuthSelector{}, time.Hour, SessionAffinityRebindOnAny)
	replacement := NewSessionAffinitySelectorWithConfig(SessionAffinityConfig{
		Fallback: &FillFirstSelector{}, TTL: time.Hour, RebindOnModels: []string{"claude-opus-5-5"},
	})
	defer replacement.Stop()
	if !replacement.AdoptBindings(previous) {
		t.Fatal("AdoptBindings() = false")
	}
	previous.Stop()
	replacement.cache.mu.RLock()
	protect := replacement.cache.protectModel
	replacement.cache.mu.RUnlock()
	if protect == nil || !protect("claude-opus-5-5") {
		t.Fatal("adopted cache does not use the replacement's rebind-never models")
	}
}

// A replacement that is already stopped must not take previous's bindings: its
// Stop has run, so nothing would ever stop the adopted cache's cleanup loop.
func TestSessionAffinityStoppedReplacementRefusesAdoption(t *testing.T) {
	previous := NewSessionAffinitySelectorWithConfig(SessionAffinityConfig{TTL: time.Hour})
	replacement := NewSessionAffinitySelectorWithConfig(SessionAffinityConfig{TTL: time.Hour})
	replacement.Stop()
	if replacement.AdoptBindings(previous) {
		t.Fatalf("stopped replacement adopted the bindings")
	}
	if got := previous.lifecycle.Load(); got != selectorActive {
		t.Fatalf("previous lifecycle = %d, want active", got)
	}
	previous.Stop()
	if got := previous.lifecycle.Load(); got != selectorStopped {
		t.Fatalf("previous lifecycle after Stop = %d, want stopped", got)
	}
}
