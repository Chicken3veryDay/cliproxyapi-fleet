package auth

import (
	"context"
	"net/http"
	"testing"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v8/internal/registry"
	cliproxyexecutor "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/executor"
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
