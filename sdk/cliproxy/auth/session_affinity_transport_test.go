package auth

import (
	"context"
	"net/http"
	"testing"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v8/internal/registry"
	cliproxyexecutor "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/executor"
	sdktranslator "github.com/router-for-me/CLIProxyAPI/v8/sdk/translator"
)

// A hub that boots before DNS works fails its first calls with "Temporary failure
// in name resolution". The bound credential is fine, so in every rebind mode the
// session must come back to it once the network is up, with its prompt cache warm.
func TestManagerSessionAffinityKeepsBindingThroughNetworkFailure(t *testing.T) {
	for _, rebindOn := range []string{SessionAffinityRebindOnAny, SessionAffinityRebindOnQuota} {
		t.Run(rebindOn, func(t *testing.T) {
			ctx := context.Background()
			provider := "affinity-network-" + rebindOn
			model := "affinity-network-model"
			boundID := provider + "-a"
			otherID := provider + "-b"

			manager := NewManager(nil, nil, nil)
			affinity := NewSessionAffinitySelectorWithConfig(SessionAffinityConfig{
				Fallback: &RoundRobinSelector{},
				TTL:      time.Hour,
				RebindOn: rebindOn,
			})
			defer affinity.Stop()
			manager.SetSelector(affinity)
			manager.RegisterExecutor(schedulerTestExecutor{provider: provider})
			for _, id := range []string{boundID, otherID} {
				if _, errRegister := manager.Register(WithSkipPersist(ctx), &Auth{ID: id, Provider: provider, Status: StatusActive}); errRegister != nil {
					t.Fatalf("Register(%s): %v", id, errRegister)
				}
				registry.GetGlobalRegistry().RegisterClient(id, provider, []*registry.ModelInfo{{ID: model}})
				t.Cleanup(func() { registry.GetGlobalRegistry().UnregisterClient(id) })
			}

			newOpts := func() cliproxyexecutor.Options {
				return cliproxyexecutor.Options{Metadata: map[string]any{
					cliproxyexecutor.DerivedSessionIDMetadataKey: "thread-network",
				}}
			}
			pick := func(opts cliproxyexecutor.Options, tried map[string]struct{}) string {
				t.Helper()
				auth, _, errPick := manager.pickNext(ctx, provider, model, opts, tried)
				if errPick != nil || auth == nil {
					t.Fatalf("pickNext() = (%v, %v)", auth, errPick)
				}
				return auth.ID
			}

			opts := newOpts()
			first := pick(opts, nil)
			manager.MarkResult(ctx, Result{AuthID: first, Provider: provider, Model: model, Success: true, Options: opts})

			// The next turn's call fails before reaching the upstream; the retry
			// loop moves this one request to the other credential.
			opts = newOpts()
			if got := pick(opts, nil); got != first {
				t.Fatalf("second turn = %q, want bound %q", got, first)
			}
			manager.MarkResult(ctx, Result{
				AuthID: first, Provider: provider, Model: model, Success: false, Options: opts,
				Error: &Error{
					Code:    transientTransportErrorCode,
					Message: `Post "https://api.anthropic.com/v1/messages": dial tcp: lookup api.anthropic.com: Temporary failure in name resolution`,
				},
			})
			retry := pick(opts, map[string]struct{}{first: {}})
			if retry == first {
				t.Fatalf("retry picked the credential it had just tried")
			}
			manager.MarkResult(ctx, Result{AuthID: retry, Provider: provider, Model: model, Success: true, Options: opts})

			if got := pick(newOpts(), nil); got != first {
				t.Fatalf("turn after the network failure = %q, want bound %q", got, first)
			}
		})
	}
}

// A session parked on the paid key while every subscription was limited moves
// back once one has room, in every rebind mode: the paid key is billed per token,
// while the move costs one uncached read on the subscription's quota.
func TestManagerSessionAffinityLeavesPaidKeyWhenSubscriptionReturns(t *testing.T) {
	for _, rebindOn := range []string{SessionAffinityRebindOnAny, SessionAffinityRebindOnQuota} {
		t.Run(rebindOn, func(t *testing.T) {
			ctx := context.Background()
			provider := "affinity-paid-" + rebindOn
			model := "affinity-paid-model"
			subID := provider + "-sub"
			paidID := provider + "-paid"

			manager := NewManager(nil, nil, nil)
			affinity := NewSessionAffinitySelectorWithConfig(SessionAffinityConfig{
				Fallback: &RoundRobinSelector{},
				TTL:      time.Hour,
				RebindOn: rebindOn,
			})
			defer affinity.Stop()
			manager.SetSelector(affinity)
			manager.RegisterExecutor(schedulerTestExecutor{provider: provider})
			for _, auth := range []*Auth{
				{ID: subID, Provider: provider, Status: StatusActive, Attributes: map[string]string{AttributeAuthKind: AuthKindOAuth}},
				{ID: paidID, Provider: provider, Status: StatusActive, Attributes: map[string]string{AttributeAuthKind: AuthKindAPIKey, "priority": "-1"}},
			} {
				if _, errRegister := manager.Register(WithSkipPersist(ctx), auth); errRegister != nil {
					t.Fatalf("Register(%s): %v", auth.ID, errRegister)
				}
				registry.GetGlobalRegistry().RegisterClient(auth.ID, provider, []*registry.ModelInfo{{ID: model}})
				t.Cleanup(func() { registry.GetGlobalRegistry().UnregisterClient(auth.ID) })
			}
			opts := func() cliproxyexecutor.Options {
				return cliproxyexecutor.Options{Metadata: map[string]any{
					cliproxyexecutor.DerivedSessionIDMetadataKey: "thread-paid",
				}}
			}
			pick := func(pickOpts cliproxyexecutor.Options) string {
				t.Helper()
				auth, _, errPick := manager.pickNext(ctx, provider, model, pickOpts, nil)
				if errPick != nil || auth == nil {
					t.Fatalf("pickNext() = (%v, %v)", auth, errPick)
				}
				manager.MarkResult(ctx, Result{AuthID: auth.ID, Provider: provider, Model: model, Success: true, Options: pickOpts})
				return auth.ID
			}

			if got := pick(opts()); got != subID {
				t.Fatalf("cold binding = %q, want the subscription", got)
			}
			manager.MarkResult(ctx, Result{
				AuthID: subID, Provider: provider, Model: model, Success: false, Options: opts(),
				Error: &Error{HTTPStatus: http.StatusTooManyRequests, Message: "would exceed your account's rate limit"},
			})
			if got := pick(opts()); got != paidID {
				t.Fatalf("binding while the subscription is limited = %q, want the paid key", got)
			}

			expireSessionAffinityPriorityModelCooldown(t, manager, subID, model)
			if got := pick(opts()); got != subID {
				t.Fatalf("binding after the subscription returned = %q, want the subscription", got)
			}
		})
	}
}

// The manager prevalidates candidates against each credential's upstream model, so
// a cooldown recorded under the route alias does not make a subscription unusable.
// A paid key that preferSubscriptions drops in favour of that subscription must
// give up its sessions, or they stay bound to it while the subscription serves them.
func TestSessionAffinityPaidKeySupersededMatchesPreferSubscriptions(t *testing.T) {
	const model = "affinity-alias-model"
	now := time.Now()
	sub := &Auth{
		ID: "alias-sub", Provider: "alias-provider", Status: StatusActive,
		Attributes: map[string]string{AttributeAuthKind: AuthKindOAuth},
		ModelStates: map[string]*ModelState{model: {
			Status: StatusError, Unavailable: true, NextRetryAfter: now.Add(time.Hour),
		}},
	}
	paid := &Auth{
		ID: "alias-paid", Provider: "alias-provider", Status: StatusActive,
		Attributes: map[string]string{AttributeAuthKind: AuthKindAPIKey, "priority": "-1"},
	}
	candidates := []*Auth{paid, sub}

	ctx := context.WithValue(context.Background(), prevalidatedAuthCandidatesKey{}, true)
	ctx = withSessionAffinityTransientAuthIDs(ctx, map[string]struct{}{paid.ID: {}})
	available, errAvailable := getSelectorAvailableAuthsAcrossPriorities(ctx, candidates, "alias-provider", model, now)
	if errAvailable != nil {
		t.Fatalf("available: %v", errAvailable)
	}
	if kept := preferSubscriptions(available); len(kept) != 1 || kept[0].ID != sub.ID {
		t.Fatalf("preferSubscriptions kept %v, want only the subscription", kept)
	}

	for _, rebindOn := range []string{SessionAffinityRebindOnAny, SessionAffinityRebindOnQuota} {
		affinity := NewSessionAffinitySelectorWithConfig(SessionAffinityConfig{TTL: time.Hour, RebindOn: rebindOn})
		if affinity.shouldPreserveBindingWhenUnavailable(ctx, candidates, model, cliproxyexecutor.Options{}, paid.ID, now) {
			t.Errorf("%s: paid binding preserved although preferSubscriptions routes to the subscription", rebindOn)
		}
		affinity.Stop()
	}
}

// Rebind-on any must never keep a binding that rebind-on quota would drop: an
// Antigravity credential whose late variant is out of quota is blocked for this
// request even though the route model itself carries no cooldown.
func TestSessionAffinityAnyIsNeverStickierThanQuota(t *testing.T) {
	const (
		provider   = "antigravity"
		routeModel = "gemini-4-hydrogen-xhigh"
		targetHigh = "gemini-4-hydrogen-high"
	)
	highThinkingBody := []byte(`{"contents":[{"role":"user","parts":[{"text":"hello"}]}],"generationConfig":{"thinkingConfig":{"thinkingLevel":"HIGH"}}}`)
	for _, rebindOn := range []string{SessionAffinityRebindOnAny, SessionAffinityRebindOnQuota} {
		t.Run(rebindOn, func(t *testing.T) {
			manager, affinity, authA, _ := setupAntigravityLateVariantAffinityFixture(t, rebindOn)
			ctx := context.Background()
			retryAfter := 155 * time.Hour
			attemptCtx := manager.newUpstreamAttemptContext(ctx)
			cliproxyexecutor.SetUpstreamAttemptModel(attemptCtx, targetHigh)
			manager.MarkResult(attemptCtx, Result{
				AuthID: authA.ID, Provider: provider, Model: routeModel, RouteModel: routeModel,
				RetryAfter: &retryAfter,
				Error:      &Error{HTTPStatus: http.StatusTooManyRequests, Message: "QUOTA_EXHAUSTED"},
			})
			currentA, ok := manager.GetByID(authA.ID)
			if !ok {
				t.Fatalf("GetByID(%s) missing", authA.ID)
			}
			opts := cliproxyexecutor.Options{
				Headers:         http.Header{"Session-Id": []string{"ag-any-vs-quota"}},
				SourceFormat:    sdktranslator.FormatGemini,
				OriginalRequest: highThinkingBody,
			}
			transient := manager.transientlyUnavailableSessionAffinityAuthIDs(ctx, affinity, []*Auth{currentA}, routeModel, opts, time.Now())
			if _, kept := transient[authA.ID]; kept {
				t.Fatalf("late variant out of quota counted as transiently out")
			}
			if affinity.shouldPreserveBindingWhenUnavailable(ctx, []*Auth{currentA}, routeModel, opts, authA.ID, time.Now()) {
				t.Fatalf("direct shouldPreserveBindingWhenUnavailable() = true for a quota-exhausted late variant")
			}
		})
	}
}
