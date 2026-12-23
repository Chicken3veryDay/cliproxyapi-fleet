package live

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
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

func TestHandleClaudeVoicePrefersAnAccountWithoutAConnection(t *testing.T) {
	for name, selector := range map[string]auth.Selector{"takes turns": nil, "fills the first": &auth.FillFirstSelector{}} {
		t.Run(name, func(t *testing.T) { testClaudeVoicePrefersFreeAccount(t, selector) })
	}
}

func testClaudeVoicePrefersFreeAccount(t *testing.T, selector auth.Selector) {
	gin.SetMode(gin.TestMode)
	accounts := make(chan string, 16)
	upstreamServer := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		upgrader := websocket.Upgrader{}
		connection, errUpgrade := upgrader.Upgrade(writer, request, nil)
		if errUpgrade != nil {
			return
		}
		defer func() { _ = connection.Close() }()
		accounts <- request.URL.Path + strings.TrimPrefix(request.Header.Get("Authorization"), "Bearer token-")
		_, _, _ = connection.ReadMessage()
	}))
	defer upstreamServer.Close()

	manager := auth.NewManager(nil, selector, nil)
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
	open := func(service string) (*websocket.Conn, string) {
		t.Helper()
		connection, _, errDial := websocket.DefaultDialer.Dial("ws"+strings.TrimPrefix(server.URL, "http")+"/v1/claude/voice/"+service, nil)
		if errDial != nil {
			t.Fatal(errDial)
		}
		return connection, <-accounts
	}
	openConnections := func() int {
		handler.claudeVoiceOpen.mu.Lock()
		defer handler.claudeVoiceOpen.mu.Unlock()
		return len(handler.claudeVoiceOpen.open)
	}

	held, busy := open("speak")
	for range 4 {
		connection, used := open("speak")
		if used == busy {
			t.Fatalf("a second connection went to %s, which has one already", used)
		}
		_ = connection.Close()
		deadline := time.Now().Add(5 * time.Second)
		for openConnections() > 1 {
			if time.Now().After(deadline) {
				t.Fatal("a closed connection is still counted")
			}
			time.Sleep(time.Millisecond)
		}
	}
	// With all of them busy it is tried all the same, and another service does not count.
	second, _ := open("speak")
	third, _ := open("speak")
	other, _ := open("listen")
	for _, connection := range []*websocket.Conn{held, second, third, other} {
		_ = connection.Close()
	}
	deadline := time.Now().Add(5 * time.Second)
	for openConnections() > 0 {
		if time.Now().After(deadline) {
			t.Fatal("closed connections are still counted")
		}
		time.Sleep(time.Millisecond)
	}
}

func TestHandleClaudeVoiceRefusedBecauseBusyIsNotLeftAlone(t *testing.T) {
	gin.SetMode(gin.TestMode)
	var open atomic.Int32
	upstreamServer := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		if open.Add(1) > 1 {
			open.Add(-1)
			writer.WriteHeader(http.StatusTooManyRequests)
			return
		}
		defer open.Add(-1)
		upgrader := websocket.Upgrader{}
		connection, errUpgrade := upgrader.Upgrade(writer, request, nil)
		if errUpgrade != nil {
			return
		}
		defer func() { _ = connection.Close() }()
		_, _, _ = connection.ReadMessage()
	}))
	defer upstreamServer.Close()

	manager := auth.NewManager(nil, nil, nil)
	manager.RegisterExecutor(&claudeCaptureExecutor{})
	if _, errRegister := manager.Register(context.Background(), &auth.Auth{
		ID: "only", Provider: "claude", Status: auth.StatusActive,
		Metadata: map[string]any{"access_token": "token"},
	}); errRegister != nil {
		t.Fatal(errRegister)
	}
	handler := NewHandler(manager, nil)
	handler.claudeVoiceBaseURL = "ws" + strings.TrimPrefix(upstreamServer.URL, "http")
	router := gin.New()
	router.GET("/v1/claude/voice/:service", handler.HandleClaudeVoice)
	server := httptest.NewServer(router)
	defer server.Close()
	target := "ws" + strings.TrimPrefix(server.URL, "http") + "/v1/claude/voice/speak"

	first, _, errDial := websocket.DefaultDialer.Dial(target, nil)
	if errDial != nil {
		t.Fatal(errDial)
	}
	_, response, errDial := websocket.DefaultDialer.Dial(target, nil)
	if errDial == nil || response == nil || response.StatusCode != http.StatusTooManyRequests {
		t.Fatalf("a second connection: got %v, %v", response, errDial)
	}
	_ = first.Close()
	for deadline := time.Now().Add(5 * time.Second); open.Load() > 0; time.Sleep(time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatal("the first connection was not closed")
		}
	}
	next, _, errDial := websocket.DefaultDialer.Dial(target, nil)
	if errDial != nil {
		t.Fatalf("the account was left alone although it is free again: %v", errDial)
	}
	_ = next.Close()
}

// While one account refuses, another one that was busy becomes free.
func TestHandleClaudeVoiceNoticesAnAccountThatBecameFree(t *testing.T) {
	gin.SetMode(gin.TestMode)
	for _, freed := range []string{"b", "a"} {
		t.Run(freed, func(t *testing.T) {
			manager := auth.NewManager(nil, &auth.FillFirstSelector{}, nil)
			manager.RegisterExecutor(&claudeCaptureExecutor{})
			for _, name := range []string{"a", "b", "c"} {
				if _, errRegister := manager.Register(context.Background(), &auth.Auth{
					ID: name, Provider: "claude", Status: auth.StatusActive,
					Metadata: map[string]any{"access_token": name},
				}); errRegister != nil {
					t.Fatal(errRegister)
				}
			}
			handler := NewHandler(manager, nil)
			release := map[string]func(){}
			for _, name := range []string{"a", "b"} {
				release[name], _ = handler.claudeVoiceOpen.take(claudeVoicePaths["speak"], name, false)
				defer release[name]()
			}
			asked := make(chan string, 16)
			upstreamServer := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
				name := strings.TrimPrefix(request.Header.Get("Authorization"), "Bearer ")
				asked <- name
				if name == "c" {
					release[freed]()
				}
				writer.Header().Set("Retry-After", "120")
				writer.WriteHeader(http.StatusTooManyRequests)
			}))
			defer upstreamServer.Close()
			handler.claudeVoiceBaseURL = "ws" + strings.TrimPrefix(upstreamServer.URL, "http")
			router := gin.New()
			router.GET("/v1/claude/voice/:service", handler.HandleClaudeVoice)
			server := httptest.NewServer(router)
			defer server.Close()
			_, _, errDial := websocket.DefaultDialer.Dial("ws"+strings.TrimPrefix(server.URL, "http")+"/v1/claude/voice/speak", nil)
			if errDial == nil {
				t.Fatal("it was not refused")
			}
			if first, second := <-asked, <-asked; first != "c" || second != freed {
				t.Errorf("asked %s and then %s, want c and then %s", first, second, freed)
			}
			for _, name := range []string{"a", "b", "c"} {
				_, rests := handler.claudeVoiceRests.Load(name)
				if want := name == "c" || name == freed; rests != want {
					t.Errorf("%s is left alone: %v, want %v", name, rests, want)
				}
			}
		})
	}
}
