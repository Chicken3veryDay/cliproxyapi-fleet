package openai

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/registry"
	"github.com/router-for-me/CLIProxyAPI/v8/sdk/api/handlers"
	coreauth "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/auth"
	coreexecutor "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/executor"
	sdkconfig "github.com/router-for-me/CLIProxyAPI/v8/sdk/config"
)

// Live state on 2026-12-04: the ChatGPT subscription rejects the model and
// the paid key is quota-cooled for an hour. Codex sleeps out any 5xx/429
// Retry-After and retries 403, so the turn hung as "running". A Codex client
// must instead get a non-retryable error naming the real cause.

const noLongWaitModel = "codex-no-long-wait-model"

type noLongWaitErr struct {
	status int
	msg    string
	hint   *time.Duration
}

func (e noLongWaitErr) Error() string              { return e.msg }
func (e noLongWaitErr) StatusCode() int            { return e.status }
func (e noLongWaitErr) RetryAfter() *time.Duration { return e.hint }

type noLongWaitExecutor struct{}

func (noLongWaitExecutor) Identifier() string { return "codex" }

func (noLongWaitExecutor) fail(auth *coreauth.Auth) error {
	if auth.ID == "nlw-sub" {
		return noLongWaitErr{status: http.StatusBadRequest, msg: `{"detail":"The 'codex-no-long-wait-model' model is not supported when using Codex with a ChatGPT account."}`}
	}
	hour := time.Hour
	return noLongWaitErr{status: http.StatusTooManyRequests, msg: `{"error":{"message":"You have no credits remaining.","type":"insufficient_quota","code":"insufficient_quota"}}`, hint: &hour}
}

func (e noLongWaitExecutor) Execute(_ context.Context, auth *coreauth.Auth, _ coreexecutor.Request, _ coreexecutor.Options) (coreexecutor.Response, error) {
	return coreexecutor.Response{}, e.fail(auth)
}

func (e noLongWaitExecutor) ExecuteStream(_ context.Context, auth *coreauth.Auth, _ coreexecutor.Request, _ coreexecutor.Options) (*coreexecutor.StreamResult, error) {
	return nil, e.fail(auth)
}

func (noLongWaitExecutor) Refresh(_ context.Context, auth *coreauth.Auth) (*coreauth.Auth, error) {
	return auth, nil
}

func (noLongWaitExecutor) CountTokens(context.Context, *coreauth.Auth, coreexecutor.Request, coreexecutor.Options) (coreexecutor.Response, error) {
	return coreexecutor.Response{}, errors.New("not implemented")
}

func (noLongWaitExecutor) HttpRequest(context.Context, *coreauth.Auth, *http.Request) (*http.Response, error) {
	return nil, errors.New("not implemented")
}

func TestCodexResponsesNeverToldToWaitWhenNoCredentialCanServe(t *testing.T) {
	gin.SetMode(gin.TestMode)
	manager := coreauth.NewManager(nil, nil, nil)
	manager.RegisterExecutor(noLongWaitExecutor{})
	for _, auth := range []*coreauth.Auth{
		{ID: "nlw-sub", Provider: "codex", Status: coreauth.StatusActive, Metadata: map[string]any{"email": "sub@example.com"}},
		{ID: "nlw-key", Provider: "codex", Status: coreauth.StatusActive, Attributes: map[string]string{"api_key": "sk-test"}},
	} {
		if _, err := manager.Register(context.Background(), auth); err != nil {
			t.Fatalf("register %s: %v", auth.ID, err)
		}
		registry.GetGlobalRegistry().RegisterClient(auth.ID, auth.Provider, []*registry.ModelInfo{{ID: noLongWaitModel}})
		id := auth.ID
		t.Cleanup(func() { registry.GetGlobalRegistry().UnregisterClient(id) })
	}
	router := gin.New()
	h := NewOpenAIResponsesAPIHandler(handlers.NewBaseAPIHandlers(&sdkconfig.SDKConfig{}, manager))
	router.POST("/v1/responses", h.Responses)
	router.POST("/v1/responses/compact", h.Compact)

	for i, stream := range []bool{true, true, false, false} {
		path := "/v1/responses"
		if i == 3 {
			path = "/v1/responses/compact"
		}
		body := `{"model":"` + noLongWaitModel + `","input":"hi","stream":` + strconv.FormatBool(stream) + `}`
		rec := httptest.NewRecorder()
		router.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, path, strings.NewReader(body)))
		got := rec.Body.String()
		t.Logf("request %d: status=%d retry-after=%q body=%s", i+1, rec.Code, rec.Header().Get("Retry-After"), got)
		if rec.Code != http.StatusBadRequest {
			t.Errorf("request %d: status %d; a Codex client retries or sleeps on anything but 400", i+1, rec.Code)
		}
		if ra := rec.Header().Get("Retry-After"); ra != "" {
			t.Errorf("request %d: Retry-After %q told the client to wait", i+1, ra)
		}
		if !strings.Contains(got, noLongWaitModel) {
			t.Errorf("request %d: body does not name the model: %s", i+1, got)
		}
		if !strings.Contains(got, "not supported") && !strings.Contains(got, "no credits") {
			t.Errorf("request %d: body hides the upstream cause: %s", i+1, got)
		}
	}
}
