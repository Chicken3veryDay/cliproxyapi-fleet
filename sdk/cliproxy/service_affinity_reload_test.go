package cliproxy

import (
	"context"
	"net/http"
	"testing"

	internalconfig "github.com/router-for-me/CLIProxyAPI/v8/internal/config"
	coreauth "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/auth"
	cliproxyexecutor "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/executor"
	"github.com/router-for-me/CLIProxyAPI/v8/sdk/config"
	sdktranslator "github.com/router-for-me/CLIProxyAPI/v8/sdk/translator"
)

// Changing a routing setting rebuilds the selector. Every live session, with or
// without a session header, must stay on the credential holding its prompt cache.
func TestServiceRoutingReloadKeepsSessionBindings(t *testing.T) {
	manager := coreauth.NewManager(nil, &coreauth.RoundRobinSelector{}, nil)
	service := &Service{cfg: &config.Config{}, coreManager: manager}
	t.Cleanup(func() {
		if stopper, ok := manager.Selector().(interface{ Stop() }); ok {
			stopper.Stop()
		}
	})
	sequence := uint64(0)
	apply := func(rebindOn string) {
		t.Helper()
		sequence++
		// Built directly: commitConfigUpdate would also replace the process-wide
		// model catalog that other tests in this package read.
		commit := configCommit{sequence: sequence, cfg: &config.Config{Routing: internalconfig.RoutingConfig{
			Strategy:                "fill-first",
			SessionAffinity:         true,
			SessionAffinityTTL:      "1h",
			SessionAffinityRebindOn: rebindOn,
		}}}
		if !service.applyManagerConfig(context.Background(), commit) {
			t.Fatalf("config apply (rebind-on %q) failed", rebindOn)
		}
	}
	explicit := func() cliproxyexecutor.Options {
		return cliproxyexecutor.Options{Headers: http.Header{"X-Session-Id": []string{"thread-1"}}, Metadata: map[string]any{}}
	}
	headerless := func(body string) cliproxyexecutor.Options {
		return cliproxyexecutor.Options{
			SourceFormat:    sdktranslator.FormatOpenAI,
			OriginalRequest: []byte(body),
			Metadata:        map[string]any{cliproxyexecutor.CallerScopeMetadataKey: "caller-a"},
		}
	}
	authA := &coreauth.Auth{ID: "auth-a", Provider: "claude", Status: coreauth.StatusActive}
	authB := &coreauth.Auth{ID: "auth-b", Provider: "claude", Status: coreauth.StatusActive}

	apply("any")
	before := manager.Selector()
	// Bind both sessions to auth-b; fill-first would otherwise choose auth-a.
	if got, errPick := before.Pick(context.Background(), "claude", "model", explicit(), []*coreauth.Auth{authB}); errPick != nil || got.ID != "auth-b" {
		t.Fatalf("explicit bind = (%v, %v)", got, errPick)
	}
	first := `{"messages":[{"role":"system","content":"stable"},{"role":"user","content":"first"}]}`
	if got, errPick := before.Pick(context.Background(), "openai", "model", headerless(first), []*coreauth.Auth{authB}); errPick != nil || got.ID != "auth-b" {
		t.Fatalf("headerless bind = (%v, %v)", got, errPick)
	}

	apply("quota")
	after := manager.Selector()
	if after == before {
		t.Fatal("changing rebind-on should install a new selector")
	}
	both := []*coreauth.Auth{authA, authB}
	if got, errPick := after.Pick(context.Background(), "claude", "model", explicit(), both); errPick != nil || got.ID != "auth-b" {
		t.Fatalf("explicit session after reload = (%v, %v), want auth-b", got, errPick)
	}
	grown := `{"messages":[{"role":"system","content":"stable"},{"role":"user","content":"first"},{"role":"assistant","content":"answer"},{"role":"user","content":"continue"}]}`
	if got, errPick := after.Pick(context.Background(), "openai", "model", headerless(grown), both); errPick != nil || got.ID != "auth-b" {
		t.Fatalf("headerless session after reload = (%v, %v), want auth-b", got, errPick)
	}
}
