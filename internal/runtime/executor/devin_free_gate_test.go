package executor

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v8/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/runtime/executor/helps"
	cliproxyauth "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/auth"
	cliproxyexecutor "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/executor"
	sdktranslator "github.com/router-for-me/CLIProxyAPI/v8/sdk/translator"
)

const devinFreeGateTestRefusal = `{"error":{"code":"resource_exhausted","message":"Reached free model rate limit. Upgrade to Max for higher limits, or switch to a different model. Your limit will reset in 3 minutes (at 23:59 UTC)."}}`

// After a free-model refusal, the next call of the same Devin user must wait in
// the hub instead of reaching upstream before the stated reset; other users and
// metered models keep going.
func TestDevinFreeGate_RefusalHoldsNextCallOfSameUser(t *testing.T) {
	for _, stream := range []bool{false, true} {
		name := "execute"
		if stream {
			name = "stream"
		}
		t.Run(name, func(t *testing.T) {
			var hits atomic.Int32
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				hits.Add(1)
				w.Header().Set("Content-Type", "application/connect+proto")
				w.WriteHeader(http.StatusOK)
				_, _ = w.Write(helps.WrapConnectEnvelopeWithFlag(helps.ConnectFlagEndStream, []byte(devinFreeGateTestRefusal)))
			}))
			defer srv.Close()

			userID := "gate-test-user-" + name + "-" + time.Now().Format("150405.000000000")
			newAuth := func(id, user string) *cliproxyauth.Auth {
				return &cliproxyauth.Auth{ID: id, Provider: "devin", Attributes: map[string]string{
					"api_key": "test-session-token", "base_url": srv.URL, "user_id": user,
				}}
			}
			exec := NewDevinExecutor(&config.Config{})
			call := func(ctx context.Context, auth *cliproxyauth.Auth, model string) error {
				payload := []byte(`{"model":"` + model + `","messages":[{"role":"user","content":"hi"}]}`)
				req := cliproxyexecutor.Request{Model: model, Payload: payload}
				opts := cliproxyexecutor.Options{SourceFormat: sdktranslator.FormatOpenAI, OriginalRequest: payload, Stream: stream}
				if !stream {
					_, err := exec.Execute(ctx, auth, req, opts)
					return err
				}
				result, err := exec.ExecuteStream(ctx, auth, req, opts)
				if err != nil {
					return err
				}
				var streamErr error
				for chunk := range result.Chunks {
					if chunk.Err != nil {
						streamErr = chunk.Err
					}
				}
				return streamErr
			}

			if err := call(context.Background(), newAuth("login-1", userID), "devin/swe-2-1"); err == nil {
				t.Fatal("first call: want the free-model refusal, got nil")
			}
			if got := hits.Load(); got != 1 {
				t.Fatalf("upstream hits after refusal = %d, want 1", got)
			}

			// Another login (org) of the same user is held until the reset.
			ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
			defer cancel()
			if err := call(ctx, newAuth("login-2", userID), "devin/swe-2-1"); !errors.Is(err, context.DeadlineExceeded) {
				t.Fatalf("held call err = %v, want context deadline exceeded", err)
			}
			if got := hits.Load(); got != 1 {
				t.Fatalf("upstream hits after held call = %d, want 1", got)
			}

			// A different Devin user is not held.
			_ = call(context.Background(), newAuth("login-3", userID+"-other"), "devin/swe-2-1")
			if got := hits.Load(); got != 2 {
				t.Fatalf("upstream hits after other user = %d, want 2", got)
			}
		})
	}
}
