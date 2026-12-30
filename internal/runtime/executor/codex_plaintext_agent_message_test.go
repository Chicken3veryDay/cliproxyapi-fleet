package executor

import (
	"bytes"
	"context"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/MoeForge/moego/ojson"
	"github.com/gorilla/websocket"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/config"
	cliproxyauth "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/auth"
	cliproxyexecutor "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/executor"
	sdktranslator "github.com/router-for-me/CLIProxyAPI/v8/sdk/translator"
	log "github.com/sirupsen/logrus"
)

func TestCodexWebsocketSteerSendsPlaintextAgentMessageAsText(t *testing.T) {
	captured := make(chan []byte, 4)
	serverDone := make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		defer close(serverDone)
		conn, errUpgrade := (&websocket.Upgrader{}).Upgrade(w, r, nil)
		if errUpgrade != nil {
			t.Errorf("upgrade websocket: %v", errUpgrade)
			return
		}
		defer func() {
			if errClose := conn.Close(); errClose != nil {
				log.Errorf("websocket close error: %v", errClose)
			}
		}()
		for turn := 0; ; turn++ {
			_, body, errRead := conn.ReadMessage()
			if errRead != nil {
				return
			}
			captured <- bytes.Clone(body)
			if ojson.GetBytes(body, "type").String() == "response.steer" {
				if errWrite := conn.WriteMessage(websocket.TextMessage, []byte(`{"type":"response.steer.accepted","steer":{"id":"s1","previous_response_id":"r0"}}`)); errWrite != nil {
					t.Errorf("write steer accepted: %v", errWrite)
					return
				}
			}
			for _, evt := range []string{
				`{"type":"response.created","response":{"id":"r` + string(rune('0'+turn)) + `","status":"in_progress","output":[]}}`,
				`{"type":"response.completed","response":{"id":"r` + string(rune('0'+turn)) + `","status":"completed","output":[]}}`,
			} {
				if errWrite := conn.WriteMessage(websocket.TextMessage, []byte(evt)); errWrite != nil {
					t.Errorf("write ws event: %v", errWrite)
					return
				}
			}
		}
	}))
	defer server.Close()

	cfg := &config.Config{
		Codex:     config.CodexConfig{ResponseSteering: true},
		SDKConfig: config.SDKConfig{DisableImageGeneration: config.DisableImageGenerationOff},
	}
	exec := NewCodexWebsocketsExecutor(cfg)
	exec.store = &codexWebsocketSessionStore{sessions: make(map[string]*codexWebsocketSession)}
	defer exec.CloseExecutionSession(t.Name())

	auth := &cliproxyauth.Auth{
		ID:       t.Name(),
		Provider: "codex",
		Attributes: map[string]string{
			cliproxyauth.AttributeAPIKey: "sk-azure-steer",
			"base_url":                   server.URL,
			"websockets":                 "true",
		},
	}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	input := make(chan cliproxyexecutor.WebsocketInput, 1)
	ctx = cliproxyexecutor.WithWebsocketInput(cliproxyexecutor.WithDownstreamWebsocket(ctx), input)
	opts := cliproxyexecutor.Options{
		SourceFormat:   sdktranslator.FormatOpenAIResponse,
		ResponseFormat: sdktranslator.FormatOpenAIResponse,
		Metadata: map[string]any{
			cliproxyexecutor.ExecutionSessionMetadataKey: t.Name(),
			cliproxyexecutor.RequestPathMetadataKey:      "/v1/responses",
		},
	}
	result, errExec := exec.ExecuteStream(ctx, auth, cliproxyexecutor.Request{
		Model:   "gpt-5.4",
		Payload: []byte(`{"model":"gpt-5.4","input":[{"role":"user","content":"turn 1"}]}`),
	}, opts)
	if errExec != nil {
		t.Fatalf("ExecuteStream() error = %v", errExec)
	}

	consumeTurn := func() {
		for {
			chunk, ok := <-result.Chunks
			if !ok {
				t.Fatal("stream closed unexpectedly")
			}
			if chunk.Err != nil {
				t.Fatalf("stream chunk error: %v", chunk.Err)
			}
			for _, line := range bytes.Split(chunk.Payload, []byte("\n")) {
				payload := bytes.TrimSpace(bytes.TrimPrefix(bytes.TrimSpace(line), []byte("data:")))
				if ojson.GetBytes(payload, "type").String() == "response.completed" {
					return
				}
			}
		}
	}

	consumeTurn()
	<-captured // initial response.create

	input <- cliproxyexecutor.WebsocketInput{
		Payload: []byte(`{"type":"response.steer","previous_response_id":"r0","input":[{"type":"agent_message","author":"/root/worker","recipient":"/root","content":[{"type":"encrypted_content","encrypted_content":"All tests passed."}]}]}`),
	}
	consumeTurn()
	steerBody := <-captured
	cancel()
	for range result.Chunks {
	}
	<-serverDone

	part := ojson.GetBytes(steerBody, "input.0.content.0")
	if part.Get("type").String() != "input_text" || part.Get("text").String() != "All tests passed." || part.Get("encrypted_content").Exists() {
		t.Fatalf("response.steer kept plain text as encrypted content: %s", steerBody)
	}
}
