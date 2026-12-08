package executor

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v8/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/runtime/executor/helps"
	cliproxyauth "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/auth"
	cliproxyexecutor "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/executor"
	sdktranslator "github.com/router-for-me/CLIProxyAPI/v8/sdk/translator"
)

// A keep-warm refresh is answered by the hub with the deferral while a
// foreground call of the same Devin user is in flight, without reaching
// upstream; once the user is idle it goes upstream like any call.
func TestDevinKeepWarm_DeferredWhileForegroundInFlight(t *testing.T) {
	for _, stream := range []bool{false, true} {
		name := "execute"
		if stream {
			name = "stream"
		}
		t.Run(name, func(t *testing.T) {
			var hits atomic.Int32
			entered := make(chan struct{}, 4)
			release := make(chan struct{})
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				first := hits.Add(1) == 1
				entered <- struct{}{}
				if first {
					<-release
				}
				w.Header().Set("Content-Type", "application/connect+proto")
				w.WriteHeader(http.StatusOK)
				_, _ = w.Write(helps.WrapConnectEnvelopeWithFlag(helps.ConnectFlagEndStream, []byte(`{}`)))
			}))
			defer srv.Close()
			var releaseOnce sync.Once
			defer releaseOnce.Do(func() { close(release) })

			userID := "keepwarm-user-" + name + "-" + time.Now().Format("150405.000000000")
			newAuth := func(id string) *cliproxyauth.Auth {
				return &cliproxyauth.Auth{ID: id, Provider: "devin", Attributes: map[string]string{
					"api_key": "test-session-token", "base_url": srv.URL, "user_id": userID,
				}}
			}
			fgAuth, refreshAuth := newAuth("keepwarm-login-1"), newAuth("keepwarm-login-2")
			exec := NewDevinExecutor(&config.Config{})
			call := func(auth *cliproxyauth.Auth, headers http.Header) error {
				payload := []byte(`{"model":"devin/swe-2-1","messages":[{"role":"user","content":"hi"}]}`)
				req := cliproxyexecutor.Request{Model: "devin/swe-2-1", Payload: payload}
				opts := cliproxyexecutor.Options{SourceFormat: sdktranslator.FormatOpenAI, OriginalRequest: payload, Stream: stream, Headers: headers}
				if !stream {
					_, err := exec.Execute(context.Background(), auth, req, opts)
					return err
				}
				result, err := exec.ExecuteStream(context.Background(), auth, req, opts)
				if err != nil {
					return err
				}
				for range result.Chunks {
				}
				return nil
			}
			keepWarm := http.Header{"X-Droid-Request-Class": {"keep-warm"}}

			fgDone := make(chan error, 1)
			go func() { fgDone <- call(fgAuth, nil) }()
			<-entered

			err := call(refreshAuth, keepWarm)
			var terminated *cliproxyexecutor.RequestTerminatedError
			if !errors.As(err, &terminated) || terminated.StatusCode() != http.StatusTooManyRequests ||
				terminated.ResponseHeaders().Get("X-Droid-Request-Deferred") != "keep-warm" {
				t.Fatalf("keep-warm during foreground: err = %v, want the keep-warm deferral", err)
			}
			if got := hits.Load(); got != 1 {
				t.Fatalf("upstream hits = %d, want 1 (deferral must not reach upstream)", got)
			}

			releaseOnce.Do(func() { close(release) })
			<-fgDone
			if err := call(refreshAuth, keepWarm); err != nil {
				var deferred *cliproxyexecutor.RequestTerminatedError
				if errors.As(err, &deferred) {
					t.Fatalf("keep-warm on an idle user was deferred: %s", deferred.ResponseBody())
				}
			}
			if got := hits.Load(); got != 2 {
				t.Fatalf("upstream hits = %d, want 2 (idle keep-warm goes upstream)", got)
			}
		})
	}
}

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
