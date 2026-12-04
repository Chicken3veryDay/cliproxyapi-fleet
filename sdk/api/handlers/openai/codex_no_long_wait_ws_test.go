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

	"github.com/MoeForge/moego/ojson"
	"github.com/gin-gonic/gin"
	"github.com/gorilla/websocket"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/registry"
	"github.com/router-for-me/CLIProxyAPI/v8/sdk/api/handlers"
	coreauth "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/auth"
	coreexecutor "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/executor"
	sdkconfig "github.com/router-for-me/CLIProxyAPI/v8/sdk/config"
)

// noLongWaitRouter serves /v1/responses and its websocket over the mixed
// incident state: the subscription rejects the model, the paid key is cooled.
func noLongWaitRouter(t *testing.T, executor coreauth.ProviderExecutor) *gin.Engine {
	t.Helper()
	gin.SetMode(gin.TestMode)
	manager := coreauth.NewManager(nil, nil, nil)
	manager.RegisterExecutor(executor)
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
	h := NewOpenAIResponsesAPIHandler(handlers.NewBaseAPIHandlers(&sdkconfig.SDKConfig{}, manager))
	router := gin.New()
	router.POST("/v1/responses", h.Responses)
	router.GET("/v1/responses/ws", h.ResponsesWebsocket)
	return router
}

func TestCodexResponsesWebsocketFailsFastWhenNoCredentialCanServe(t *testing.T) {
	router := noLongWaitRouter(t, noLongWaitExecutor{})
	// The first turn cools both credentials, as in the incident.
	prime := httptest.NewRecorder()
	router.ServeHTTP(prime, httptest.NewRequest(http.MethodPost, "/v1/responses", strings.NewReader(`{"model":"`+noLongWaitModel+`","input":"hi"}`)))

	server := httptest.NewServer(router)
	defer server.Close()
	conn, _, errDial := websocket.DefaultDialer.Dial("ws"+strings.TrimPrefix(server.URL, "http")+"/v1/responses/ws", nil)
	if errDial != nil {
		t.Fatalf("dial: %v", errDial)
	}
	defer func() { _ = conn.Close() }()
	_ = conn.SetReadDeadline(time.Now().Add(10 * time.Second))
	if err := conn.WriteMessage(websocket.TextMessage, []byte(`{"type":"response.create","model":"`+noLongWaitModel+`","input":[]}`)); err != nil {
		t.Fatalf("write: %v", err)
	}

	_, frame, errRead := conn.ReadMessage()
	if errRead != nil {
		t.Fatalf("no error frame before the socket ended: %v", errRead)
	}
	t.Logf("frame: %s", frame)
	if got := ojson.GetBytesNoCopy(frame, "type").String(); got != wsEventTypeError {
		t.Fatalf("frame type %q, want %q", got, wsEventTypeError)
	}
	if got := ojson.GetBytesNoCopy(frame, "status").Int(); got != http.StatusBadRequest {
		t.Errorf("frame status %d, want 400", got)
	}
	message := ojson.GetBytesNoCopy(frame, "error.message").String()
	if !strings.Contains(message, noLongWaitModel) || !strings.Contains(message, "not supported") {
		t.Errorf("frame message hides the model or upstream cause: %q", message)
	}
	if strings.Contains(strings.ToLower(string(frame)), "retry-after") {
		t.Errorf("frame tells the client to wait: %s", frame)
	}

	_, _, errRead = conn.ReadMessage()
	var closeErr *websocket.CloseError
	if !errors.As(errRead, &closeErr) {
		t.Fatalf("socket ended without a close handshake: %v", errRead)
	}
	if closeErr.Code != websocket.CloseNormalClosure {
		t.Errorf("close code %d, want %d", closeErr.Code, websocket.CloseNormalClosure)
	}
}

// cooldownExecutor fails every credential with 429 and the given Retry-After,
// except nlw-sub when subRejectsModel is set.
type cooldownExecutor struct {
	noLongWaitExecutor
	wait            time.Duration
	subRejectsModel bool
}

func (e cooldownExecutor) fail(auth *coreauth.Auth) error {
	if e.subRejectsModel && auth.ID == "nlw-sub" {
		return e.noLongWaitExecutor.fail(auth)
	}
	wait := e.wait
	return noLongWaitErr{status: http.StatusTooManyRequests, msg: `{"error":{"message":"rate limited","type":"rate_limit_error"}}`, hint: &wait}
}

func (e cooldownExecutor) Execute(_ context.Context, auth *coreauth.Auth, _ coreexecutor.Request, _ coreexecutor.Options) (coreexecutor.Response, error) {
	return coreexecutor.Response{}, e.fail(auth)
}

func (e cooldownExecutor) ExecuteStream(_ context.Context, auth *coreauth.Auth, _ coreexecutor.Request, _ coreexecutor.Options) (*coreexecutor.StreamResult, error) {
	return nil, e.fail(auth)
}

func TestCodexResponsesKeepsRetryAfterUnlessWaitIsLong(t *testing.T) {
	for _, tc := range []struct {
		name     string
		executor cooldownExecutor
		check    func(t *testing.T, status int, retryAfter, body string)
	}{
		{
			name:     "short wait stays retryable",
			executor: cooldownExecutor{wait: 2 * time.Minute, subRejectsModel: true},
			check: func(t *testing.T, status int, retryAfter, body string) {
				if status != http.StatusServiceUnavailable && status != http.StatusTooManyRequests {
					t.Errorf("status %d, want 503 or 429", status)
				}
				if seconds, err := strconv.Atoi(retryAfter); err != nil || seconds <= 0 || seconds > 120 {
					t.Errorf("Retry-After %q, want 1..120 s", retryAfter)
				}
			},
		},
		{
			name:     "pure quota cooldown stays usage_limit_reached",
			executor: cooldownExecutor{wait: time.Hour},
			check: func(t *testing.T, status int, _, body string) {
				if status != http.StatusTooManyRequests {
					t.Errorf("status %d, want 429", status)
				}
				if !strings.Contains(body, "usage_limit_reached") {
					t.Errorf("body is not usage_limit_reached: %s", body)
				}
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			router := noLongWaitRouter(t, tc.executor)
			for i, stream := range []bool{true, true, false} {
				body := `{"model":"` + noLongWaitModel + `","input":"hi","stream":` + strconv.FormatBool(stream) + `}`
				rec := httptest.NewRecorder()
				router.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/v1/responses", strings.NewReader(body)))
				t.Logf("request %d: status=%d retry-after=%q body=%s", i+1, rec.Code, rec.Header().Get("Retry-After"), rec.Body.String())
				if i > 0 {
					tc.check(t, rec.Code, rec.Header().Get("Retry-After"), rec.Body.String())
				}
			}
		})
	}
}
