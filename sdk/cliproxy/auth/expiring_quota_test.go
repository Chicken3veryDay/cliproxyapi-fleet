package auth

import (
	"context"
	"net/http"
	"strconv"
	"testing"
	"time"

	cliproxyexecutor "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/executor"
)

func claudeSubscription(id string, now time.Time, resetIn time.Duration, used, shortUsed float64) *Auth {
	return &Auth{
		ID: id, Provider: "claude", Status: StatusActive,
		Metadata: map[string]any{"type": "claude", "access_token": "test", "email": id + "@example.com"},
		Quota: QuotaState{resetWindows: quotaResetWindows{
			long:  quotaWindowReset{at: now.Add(resetIn), observedAt: now, used: used, usedKnown: true},
			short: quotaWindowReset{at: now.Add(3 * time.Hour), observedAt: now, used: shortUsed, usedKnown: true},
		}},
	}
}

func TestExpiringQuotaTarget(t *testing.T) {
	now := time.Now()
	const day = 24 * time.Hour
	bound := claudeSubscription("bound", now, 5*day, 0.19, 0.1)
	unknownUse := claudeSubscription("t", now, 15*time.Hour, 0, 0)
	unknownUse.Quota.resetWindows.long.usedKnown = false
	staleShort := claudeSubscription("t", now, 15*time.Hour, 0.04, 0.99)
	staleShort.Quota.resetWindows.short.at = now.Add(-time.Minute)
	noShort := claudeSubscription("t", now, 15*time.Hour, 0.04, 0)
	noShort.Quota.resetWindows.short = quotaWindowReset{}
	shortUseUnknown := claudeSubscription("t", now, 15*time.Hour, 0.04, 0)
	shortUseUnknown.Quota.resetWindows.short.usedKnown = false
	paid := claudeSubscription("t", now, 15*time.Hour, 0.04, 0)
	paid.Metadata = nil
	paid.Attributes = map[string]string{"api_key": "test", "priority": "-1"}
	codex := claudeSubscription("t", now, 15*time.Hour, 0.04, 0)
	codex.Provider = "codex"
	tests := []struct {
		name   string
		bound  *Auth
		others []*Auth
		within time.Duration
		want   string
	}{
		{"expiring with quota left", bound, []*Auth{claudeSubscription("t", now, 15*time.Hour, 0.04, 0)}, day, "t"},
		{"disabled", bound, []*Auth{claudeSubscription("t", now, 15*time.Hour, 0.04, 0)}, 0, ""},
		{"reset outside the window", bound, []*Auth{claudeSubscription("t", now, 25*time.Hour, 0.04, 0)}, day, ""},
		{"reset imminent", bound, []*Auth{claudeSubscription("t", now, 30*time.Minute, 0.04, 0)}, day, ""},
		{"window already reset", bound, []*Auth{claudeSubscription("t", now, -time.Hour, 0.04, 0)}, day, ""},
		{"little quota left", bound, []*Auth{claudeSubscription("t", now, 15*time.Hour, 0.95, 0)}, day, ""},
		{"short window half used", bound, []*Auth{claudeSubscription("t", now, 15*time.Hour, 0.04, 0.5)}, day, ""},
		{"short window already reset", bound, []*Auth{staleShort}, day, "t"},
		{"exactly a tenth left", bound, []*Auth{claudeSubscription("t", now, 15*time.Hour, 0.90, 0)}, day, "t"},
		{"no short limit", bound, []*Auth{noShort}, day, "t"},
		{"short window usage unknown", bound, []*Auth{shortUseUnknown}, day, ""},
		{"equal resets pick the lower id", bound, []*Auth{claudeSubscription("b", now, 15*time.Hour, 0.04, 0), claudeSubscription("a", now, 15*time.Hour, 0.04, 0)}, day, "a"},
		{"unknown usage", bound, []*Auth{unknownUse}, day, ""},
		{"paid key", bound, []*Auth{paid}, day, ""},
		{"other provider", bound, []*Auth{codex}, day, ""},
		{"bound quota expiring too", claudeSubscription("bound", now, 20*time.Hour, 0.5, 0), []*Auth{claudeSubscription("t", now, 15*time.Hour, 0.04, 0)}, day, ""},
		{"bound window unknown", resetAuth("bound", time.Time{}, time.Time{}), []*Auth{claudeSubscription("t", now, 15*time.Hour, 0.04, 0)}, day, ""},
		{"earliest reset wins", bound, []*Auth{claudeSubscription("a", now, 20*time.Hour, 0.04, 0), claudeSubscription("b", now, 5*time.Hour, 0.5, 0)}, day, "b"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := ""
			if target := expiringQuotaTarget(tt.bound, append([]*Auth{tt.bound}, tt.others...), tt.within, now); target != nil {
				got = target.ID
			}
			if got != tt.want {
				t.Fatalf("target = %q, want %q", got, tt.want)
			}
		})
	}
}

func TestSessionAffinityMovesToExpiringQuotaOnce(t *testing.T) {
	now := time.Now()
	const model = "claude-opus-5-6"
	bound := claudeSubscription("bound", now, 5*24*time.Hour, 0.19, 0.1)
	target := claudeSubscription("target", now, 15*time.Hour, 0.04, 0)
	setup := func(t *testing.T, cfg SessionAffinityConfig) func(auths ...*Auth) string {
		t.Helper()
		cfg.Fallback, cfg.TTL, cfg.RebindOn = &RemainingPerDaySelector{}, time.Hour, SessionAffinityRebindOnQuota
		selector := NewSessionAffinitySelectorWithConfig(cfg)
		t.Cleanup(selector.Stop)
		return func(auths ...*Auth) string {
			t.Helper()
			opts := cliproxyexecutor.Options{Headers: http.Header{"X-Session-Id": []string{"thread-1"}}, Metadata: map[string]any{}}
			got, errPick := selector.Pick(context.Background(), "mixed", model, opts, auths)
			if errPick != nil || got == nil {
				t.Fatalf("Pick() = %v, %v", got, errPick)
			}
			return got.ID
		}
	}
	check := func(t *testing.T, got, want string) {
		t.Helper()
		if got != want {
			t.Fatalf("picked %s, want %s", got, want)
		}
	}

	t.Run("moves and stays", func(t *testing.T) {
		pick := setup(t, SessionAffinityConfig{RebindExpiringWithin: 24 * time.Hour})
		check(t, pick(bound), "bound")
		check(t, pick(bound, target), "target")
		// The target's short window filling up stops new moves but sends nobody back.
		busy := claudeSubscription("target", now, 15*time.Hour, 0.3, 0.9)
		check(t, pick(bound, busy), "target")
		// After its weekly reset neither account is expiring.
		check(t, pick(bound, claudeSubscription("target", now, 7*24*time.Hour, 0, 0)), "target")
	})
	t.Run("pinned request keeps the binding", func(t *testing.T) {
		selector := NewSessionAffinitySelectorWithConfig(SessionAffinityConfig{TTL: time.Hour, RebindExpiringWithin: 24 * time.Hour})
		t.Cleanup(selector.Stop)
		for _, auths := range [][]*Auth{{bound}, {bound, target}} {
			opts := cliproxyexecutor.Options{Headers: http.Header{"X-Session-Id": []string{"thread-1"}}, Metadata: map[string]any{cliproxyexecutor.PinnedAuthMetadataKey: bound.ID}}
			got, errPick := selector.Pick(context.Background(), "mixed", model, opts, auths)
			if errPick != nil || got == nil || got.ID != bound.ID {
				t.Fatalf("Pick() = %v, %v", got, errPick)
			}
		}
	})
	t.Run("disabled keeps the binding", func(t *testing.T) {
		pick := setup(t, SessionAffinityConfig{})
		check(t, pick(bound), "bound")
		check(t, pick(bound, target), "bound")
	})
	t.Run("never-rebind model keeps the binding", func(t *testing.T) {
		pick := setup(t, SessionAffinityConfig{RebindExpiringWithin: 24 * time.Hour, RebindOnModels: []string{model}})
		check(t, pick(bound), "bound")
		check(t, pick(bound, target), "bound")
	})
}

// Some subscriptions report only a weekly window. They must still receive sessions.
func TestExpiringQuotaTarget_WeeklyOnlyHeaders(t *testing.T) {
	now := time.Now()
	target := claudeSubscription("t", now, 0, 0, 0)
	target.Quota.resetWindows = quotaResetWindows{}
	target.Quota.resetWindows.observe("claude", map[string]string{
		"Anthropic-Ratelimit-Unified-7d-Utilization": "0.06",
		"Anthropic-Ratelimit-Unified-7d-Reset":       strconv.FormatInt(now.Add(15*time.Hour).Unix(), 10),
	}, now)
	bound := claudeSubscription("bound", now, 100*time.Hour, 0.2, 0.2)
	if got := expiringQuotaTarget(bound, []*Auth{bound, target}, 24*time.Hour, now); got != target {
		t.Fatalf("target = %v, want the weekly-only subscription", got)
	}
}
