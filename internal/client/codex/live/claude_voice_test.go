package live

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/gorilla/websocket"
	"github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/auth"
)

type claudeCaptureExecutor struct{ captureExecutor }

func (*claudeCaptureExecutor) Identifier() string { return "claude" }

func (*claudeCaptureExecutor) PrepareRequest(request *http.Request, selected *auth.Auth) error {
	token, _ := selected.Metadata["access_token"].(string)
	request.Header.Set("Authorization", "Bearer "+token)
	return nil
}

func TestHandleClaudeVoice(t *testing.T) {
	gin.SetMode(gin.TestMode)
	requests := make(chan *http.Request, 16)
	upstreamServer := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		requests <- request
		if refused := request.URL.Query().Get("voice"); refused == "refused" || refused == strings.TrimPrefix(request.Header.Get("Authorization"), "Bearer ") {
			writer.WriteHeader(http.StatusForbidden)
			return
		}
		upgrader := websocket.Upgrader{}
		connection, errUpgrade := upgrader.Upgrade(writer, request, nil)
		if errUpgrade != nil {
			return
		}
		defer func() { _ = connection.Close() }()
		kind, payload, errRead := connection.ReadMessage()
		if errRead != nil {
			return
		}
		_ = connection.WriteMessage(kind, append([]byte("echo "), payload...))
		_ = connection.WriteMessage(websocket.BinaryMessage, []byte{1, 2, 3})
	}))
	defer upstreamServer.Close()

	manager := auth.NewManager(nil, nil, nil)
	manager.RegisterExecutor(&claudeCaptureExecutor{})
	for _, name := range []string{"one", "two"} {
		if _, errRegister := manager.Register(context.Background(), &auth.Auth{
			ID: name, Provider: "claude", Status: auth.StatusActive,
			Metadata: map[string]any{"access_token": "token-" + name},
		}); errRegister != nil {
			t.Fatal(errRegister)
		}
	}
	handler := NewHandler(manager, nil)
	handler.claudeVoiceBaseURL = "ws" + strings.TrimPrefix(upstreamServer.URL, "http")
	router := gin.New()
	router.GET("/v1/claude/voice/:service", handler.HandleClaudeVoice)
	server := httptest.NewServer(router)
	defer server.Close()
	base := "ws" + strings.TrimPrefix(server.URL, "http") + "/v1/claude/voice/"

	used := map[string]bool{}
	for service, path := range claudeVoicePaths {
		headers := http.Header{"Authorization": {"Bearer client-key"}, "X-Config-Keyterms": {`["Cider"]`}}
		connection, _, errDial := websocket.DefaultDialer.Dial(base+service+"?voice=buttery&auth_token=client-key", headers)
		if errDial != nil {
			t.Fatalf("%s: %v", service, errDial)
		}
		_ = connection.SetReadDeadline(time.Now().Add(5 * time.Second))
		_ = connection.WriteMessage(websocket.TextMessage, []byte("hi"))
		if _, payload, errRead := connection.ReadMessage(); errRead != nil || string(payload) != "echo hi" {
			t.Fatalf("%s: got %q, %v", service, payload, errRead)
		}
		if kind, payload, errRead := connection.ReadMessage(); errRead != nil || kind != websocket.BinaryMessage || len(payload) != 3 {
			t.Fatalf("%s: audio was not relayed: %d %v %v", service, kind, payload, errRead)
		}
		_ = connection.Close()
		request := <-requests
		if request.URL.Path != path || request.URL.RawQuery != "voice=buttery" {
			t.Errorf("%s went to %s", service, request.URL)
		}
		if request.Header.Get("x-config-keyterms") != `["Cider"]` {
			t.Errorf("the words to know were not passed on")
		}
		used[request.Header.Get("Authorization")] = true
	}
	if !used["Bearer token-one"] || !used["Bearer token-two"] {
		t.Errorf("both accounts should be used, got %v", used)
	}

	// One account is refused: the other one is used, also the next time, without asking again.
	for range 3 {
		connection, _, errDial := websocket.DefaultDialer.Dial(base+"speak?voice=token-one", nil)
		if errDial != nil {
			t.Fatalf("the other account was not used: %v", errDial)
		}
		_ = connection.Close()
	}
	refusals := 0
	for len(requests) > 0 {
		if (<-requests).Header.Get("Authorization") == "Bearer token-one" {
			refusals++
		}
	}
	if refusals != 1 {
		t.Errorf("the refused account was asked %d times, want 1", refusals)
	}
	handler.claudeVoiceRests.Clear()

	for target, want := range map[string]int{"other": http.StatusNotFound, "speak?voice=refused": http.StatusForbidden} {
		connection, response, errDial := websocket.DefaultDialer.Dial(base+target, nil)
		if errDial == nil {
			_ = connection.Close()
			t.Fatalf("%s was accepted", target)
		}
		if response == nil || response.StatusCode != want {
			t.Errorf("%s: got %v, want %d", target, response, want)
		}
	}
}
