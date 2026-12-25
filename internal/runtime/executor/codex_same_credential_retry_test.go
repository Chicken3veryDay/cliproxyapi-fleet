package executor

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"sync"
	"testing"

	"github.com/google/uuid"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/registry"
	cliproxyauth "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/auth"
	cliproxyexecutor "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/executor"
	sdktranslator "github.com/router-for-me/CLIProxyAPI/v8/sdk/translator"
)

// A Codex answer that breaks off inside its gzip header fails before the
// executor records response headers. The upstream has billed the prompt, so the
// session's credential must not be sent the request again.
func TestCodexUndecodableAnswerIsNotRepeatedOnSameCredential(t *testing.T) {
	var mu sync.Mutex
	var keys []string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		mu.Lock()
		keys = append(keys, r.Header.Get("Authorization"))
		call := len(keys)
		mu.Unlock()
		w.Header().Set("Content-Type", "text/event-stream")
		if call == 2 {
			w.Header().Set("Content-Encoding", "gzip")
			_, _ = w.Write([]byte{0x1f, 0x8b, 0x08})
			return
		}
		_, _ = io.WriteString(w, "data: {\"type\":\"response.completed\",\"response\":{\"id\":\"resp_1\",\"object\":\"response\",\"status\":\"completed\",\"output\":[{\"type\":\"message\",\"role\":\"assistant\",\"content\":[{\"type\":\"output_text\",\"text\":\"ok\"}]}],\"usage\":{\"input_tokens\":1,\"output_tokens\":1,\"total_tokens\":2}}}\n\n")
	}))
	defer server.Close()

	selector := cliproxyauth.NewSessionAffinitySelectorWithConfig(cliproxyauth.SessionAffinityConfig{Fallback: &cliproxyauth.FillFirstSelector{}})
	defer selector.Stop()
	manager := cliproxyauth.NewManager(nil, selector, nil)
	manager.SetRetryConfig(1, 0, 0)
	manager.RegisterExecutor(NewCodexExecutor(&config.Config{}))
	model := "gpt-5.4"
	for range 2 {
		id := uuid.NewString()
		registry.GetGlobalRegistry().RegisterClient(id, "codex", []*registry.ModelInfo{{ID: model}})
		defer registry.GetGlobalRegistry().UnregisterClient(id)
		if _, errRegister := manager.Register(context.Background(), &cliproxyauth.Auth{
			ID: id, Provider: "codex", Attributes: map[string]string{"api_key": id, "base_url": server.URL},
		}); errRegister != nil {
			t.Fatal(errRegister)
		}
	}

	payload := []byte(`{"model":"gpt-5.4","input":"hello"}`)
	for range 2 {
		if _, errExecute := manager.Execute(context.Background(), []string{"codex"}, cliproxyexecutor.Request{Model: model, Payload: payload}, cliproxyexecutor.Options{
			SourceFormat:    sdktranslator.FormatOpenAIResponse,
			OriginalRequest: payload,
			Headers:         http.Header{"X-Claude-Code-Session-Id": {"codex-undecodable-answer"}},
		}); errExecute != nil {
			t.Fatalf("Execute: %v", errExecute)
		}
	}
	mu.Lock()
	defer mu.Unlock()
	if len(keys) != 3 || keys[0] != keys[1] || slices.Contains(keys[:2], keys[2]) {
		t.Fatalf("credentials called = %v, want the bound one twice, then the other", keys)
	}
}
