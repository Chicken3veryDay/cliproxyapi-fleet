package executor

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/MoeForge/moego/ojson"
	"github.com/gorilla/websocket"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/registry"
	cliproxyauth "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/auth"
	cliproxyexecutor "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/executor"
	sdktranslator "github.com/router-for-me/CLIProxyAPI/v8/sdk/translator"
)

// codexNativePersistentTurnMetadata is the x-codex-turn-metadata string native
// Codex 0.177.4 sends for its persistent reasoning effort.
const codexNativePersistentTurnMetadata = `{\"model\":\"gpt-6.3-astra\",\"reasoning_effort\":\"persistent\",\"window_id\":\"w-rc13\",\"turn_id\":\"t-1\"}`

func TestCodexExecutorPassesNativePersistentReasoningThrough(t *testing.T) {
	const model = "gpt-6.3-astra"
	const completed = `{"type":"response.completed","response":{"id":"resp_persistent","object":"response","status":"completed","model":"gpt-6.3-astra","output":[],"usage":{"input_tokens":1,"output_tokens":1,"total_tokens":2}}}`
	persistent := `{"model":"gpt-6.3-astra","instructions":"x","reasoning":{"effort":"disabled","context":"all_turns","summary":"auto"},"client_metadata":{"x-codex-window-id":"w-rc13","x-codex-turn-metadata":"` + codexNativePersistentTurnMetadata + `"},"input":[{"role":"user","content":"hi"}]}`
	regular := strings.Replace(strings.Replace(persistent, `"effort":"disabled","context":"all_turns"`, `"effort":"xhigh"`, 1), `\"persistent\"`, `\"xhigh\"`, 1)
	for _, mode := range []string{"http", "stream", "websocket", "websocket stream preparation"} {
		for _, tc := range []struct {
			name        string
			body        string
			modes       []string
			wantEffort  string
			wantContext string
			wantErr     bool
		}{
			{name: "native persistent", body: persistent, modes: []string{"ultra", "persistent"}, wantEffort: "disabled", wantContext: "all_turns"},
			{name: "regular xhigh", body: regular, modes: []string{"ultra", "persistent"}, wantEffort: "xhigh"},
			{name: "disabled on model without persistent mode", body: persistent, modes: []string{"ultra"}, wantErr: true},
		} {
			t.Run(mode+"/"+tc.name, func(t *testing.T) {
				captured := make(chan []byte, 1)
				server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					if websocket.IsWebSocketUpgrade(r) {
						conn, errUpgrade := (&websocket.Upgrader{}).Upgrade(w, r, nil)
						if errUpgrade != nil {
							t.Errorf("upgrade websocket: %v", errUpgrade)
							return
						}
						defer func() {
							if errClose := conn.Close(); errClose != nil {
								t.Errorf("close websocket: %v", errClose)
							}
						}()
						_, body, errRead := conn.ReadMessage()
						if errRead != nil {
							t.Errorf("read websocket: %v", errRead)
							return
						}
						captured <- body
						if errWrite := conn.WriteMessage(websocket.TextMessage, []byte(completed)); errWrite != nil {
							t.Errorf("write websocket: %v", errWrite)
						}
						return
					}
					body, errRead := io.ReadAll(r.Body)
					if errRead != nil {
						t.Errorf("read request: %v", errRead)
						return
					}
					captured <- body
					w.Header().Set("Content-Type", "text/event-stream")
					_, _ = io.WriteString(w, "data: "+completed+"\n\n")
				}))
				defer server.Close()

				auth := &cliproxyauth.Auth{
					ID:         "codex-rc13-persistent-" + mode,
					Provider:   "codex",
					Attributes: map[string]string{"base_url": server.URL, "api_key": "sk-test"},
				}
				registry.GetGlobalRegistry().RegisterClient(auth.ID, "codex", []*registry.ModelInfo{{
					ID: model, Object: "model", OwnedBy: "openai", Type: "openai",
					Thinking:                   &registry.ThinkingSupport{Levels: []string{"low", "medium", "high", "xhigh", "max"}, Modes: tc.modes},
					SupportConfigurationUpdate: true,
				}})
				t.Cleanup(func() { registry.GetGlobalRegistry().UnregisterClient(auth.ID) })

				cfg := &config.Config{SDKConfig: config.SDKConfig{DisableImageGeneration: config.DisableImageGenerationAll}}
				req := cliproxyexecutor.Request{Model: model, Payload: []byte(tc.body)}
				opts := cliproxyexecutor.Options{SourceFormat: sdktranslator.FromString("openai-response")}
				var err error
				switch mode {
				case "stream":
					var result *cliproxyexecutor.StreamResult
					result, err = NewCodexExecutor(cfg).ExecuteStream(context.Background(), auth, req, opts)
					if err == nil {
						for chunk := range result.Chunks {
							if chunk.Err != nil {
								t.Errorf("stream chunk: %v", chunk.Err)
							}
						}
					}
				case "websocket":
					_, err = NewCodexWebsocketsExecutor(cfg).Execute(context.Background(), auth, req, opts)
				case "websocket stream preparation":
					prepared, errPrepare := NewCodexWebsocketsExecutor(cfg).prepareCodexWebsocketStream(context.Background(), auth, req, opts)
					err = errPrepare
					if err == nil {
						captured <- prepared.clientBody
					}
				default:
					_, err = NewCodexExecutor(cfg).Execute(context.Background(), auth, req, opts)
				}
				if tc.wantErr {
					if err == nil || !strings.Contains(err.Error(), "not supported") {
						t.Fatalf("error = %v, want level not supported", err)
					}
					select {
					case body := <-captured:
						t.Fatalf("rejected request reached upstream: %s", body)
					default:
					}
					return
				}
				if err != nil {
					t.Fatalf("execute request: %v", err)
				}
				var body []byte
				select {
				case body = <-captured:
				default:
					t.Fatal("upstream request was not captured")
				}
				if got := ojson.GetBytes(body, "reasoning.effort").String(); got != tc.wantEffort {
					t.Fatalf("reasoning.effort = %q, want %q; body=%s", got, tc.wantEffort, body)
				}
				if got := ojson.GetBytes(body, "reasoning.context").String(); got != tc.wantContext {
					t.Fatalf("reasoning.context = %q, want %q; body=%s", got, tc.wantContext, body)
				}
				if want := ojson.Get(tc.body, "client_metadata.x-codex-turn-metadata").String(); ojson.GetBytes(body, "client_metadata.x-codex-turn-metadata").String() != want {
					t.Fatalf("x-codex-turn-metadata changed; body=%s", body)
				}
			})
		}
	}
}
