package devinbridge

import (
	"bytes"
	"context"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/MoeForge/moego/json"
	"github.com/MoeForge/moego/ojson"
	"github.com/gin-gonic/gin"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/config"
)

func init() {
	gin.SetMode(gin.TestMode)
}

type fakeChatDevin struct {
	mu           sync.Mutex
	sessions     map[string]map[string]any
	messages     map[string][]map[string]string
	terminated   []string
	pollCount    map[string]int
	refuseCreate bool
	quotaStop    bool
	replySeq     func(sid string, poll int, userMsgs []string) (status, detail string, devinMsgs []string)
	srv          *httptest.Server
}

func newFakeChatDevin(t *testing.T, replySeq func(sid string, poll int, userMsgs []string) (string, string, []string)) *fakeChatDevin {
	t.Helper()
	f := &fakeChatDevin{
		sessions:  map[string]map[string]any{},
		messages:  map[string][]map[string]string{},
		pollCount: map[string]int{},
		replySeq:  replySeq,
	}
	f.srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		f.mu.Lock()
		defer f.mu.Unlock()
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/toggleable-agent-versions":
			ids := []string{}
			active := 0
			for bare, s := range f.sessions {
				if s["status"] == "running" {
					active++
					ids = append(ids, "devin-"+bare)
				}
			}
			writeFakeJSON(w, http.StatusOK, map[string]any{
				"free_for_teams_eligible":       true,
				"free_for_teams_active":         active,
				"free_for_teams_limit":          2,
				"free_for_teams_slot_devin_ids": ids,
			})
		case r.Method == http.MethodPost && r.URL.Path == "/api/sessions":
			if f.refuseCreate {
				writeFakeJSON(w, http.StatusForbidden, map[string]string{
					"detail": "Free (powered by SWE-2.1) is only for sessions a person starts from the webapp.",
				})
				return
			}
			var body map[string]any
			_ = json.NewDecoder(r.Body).Decode(&body)
			id, _ := body["devin_id"].(string)
			bare := strings.TrimPrefix(id, "devin-")
			prompt, _ := body["user_message"].(string)
			f.sessions[bare] = map[string]any{"session_id": bare, "status": "running", "status_detail": "working"}
			f.messages[bare] = []map[string]string{{"source": "user", "message": prompt}}
			writeFakeJSON(w, http.StatusOK, map[string]any{"devin_id": id, "is_new_session": true})
		case r.Method == http.MethodGet && strings.HasPrefix(r.URL.Path, "/v3/organizations/org-aaa/sessions/") && strings.HasSuffix(r.URL.Path, "/messages"):
			bare := strings.TrimSuffix(strings.TrimPrefix(r.URL.Path, "/v3/organizations/org-aaa/sessions/"), "/messages")
			writeFakeJSON(w, http.StatusOK, map[string]any{"items": f.messages[bare]})
		case r.Method == http.MethodPost && strings.HasPrefix(r.URL.Path, "/v3/organizations/org-aaa/sessions/") && strings.HasSuffix(r.URL.Path, "/messages"):
			bare := strings.TrimSuffix(strings.TrimPrefix(r.URL.Path, "/v3/organizations/org-aaa/sessions/"), "/messages")
			var body map[string]string
			_ = json.NewDecoder(r.Body).Decode(&body)
			f.messages[bare] = append(f.messages[bare], map[string]string{"source": "user", "message": body["message"]})
			f.sessions[bare]["status"] = "running"
			f.sessions[bare]["status_detail"] = "working"
			writeFakeJSON(w, http.StatusOK, map[string]any{"ok": true})
		case r.Method == http.MethodDelete && strings.HasPrefix(r.URL.Path, "/v3/organizations/org-aaa/sessions/"):
			bare := strings.TrimPrefix(r.URL.Path, "/v3/organizations/org-aaa/sessions/")
			f.terminated = append(f.terminated, bare)
			if s, ok := f.sessions[bare]; ok {
				s["status"] = "terminated"
			}
			writeFakeJSON(w, http.StatusOK, map[string]any{"status": "terminated"})
		case r.Method == http.MethodGet && strings.HasPrefix(r.URL.Path, "/v3/organizations/org-aaa/sessions/"):
			bare := strings.TrimPrefix(r.URL.Path, "/v3/organizations/org-aaa/sessions/")
			s, ok := f.sessions[bare]
			if !ok {
				writeFakeJSON(w, http.StatusNotFound, map[string]string{"detail": "not found"})
				return
			}
			f.pollCount[bare]++
			if f.quotaStop {
				s["status"] = "suspended"
				s["status_detail"] = "out_of_quota"
				writeFakeJSON(w, http.StatusOK, s)
				return
			}
			if f.replySeq != nil {
				var userMsgs []string
				for _, m := range f.messages[bare] {
					if m["source"] == "user" {
						userMsgs = append(userMsgs, m["message"])
					}
				}
				st, det, devinMsgs := f.replySeq(bare, f.pollCount[bare], userMsgs)
				s["status"] = st
				s["status_detail"] = det
				var combined []map[string]string
				for _, u := range userMsgs {
					combined = append(combined, map[string]string{"source": "user", "message": u})
				}
				for _, d := range devinMsgs {
					combined = append(combined, map[string]string{"source": "devin", "message": d})
				}
				f.messages[bare] = combined
			}
			writeFakeJSON(w, http.StatusOK, s)
		default:
			writeFakeJSON(w, http.StatusNotFound, map[string]string{"detail": "no route " + r.URL.Path})
		}
	}))
	t.Cleanup(f.srv.Close)
	return f
}

func newChatTestHandler(t *testing.T, srvURL string) (*Handler, *gin.Engine) {
	t.Helper()
	cfg := &config.Config{
		DevinBridge: config.DevinBridgeConfig{
			Enabled:           true,
			BaseURL:           srvURL,
			WebappBaseURL:     srvURL,
			WebappToken:       "auth1_chat_test_token_1234567890",
			CDPURL:            "none",
			FreeOnly:          true,
			MaxSessionsPerOrg: 2,
			Orgs: []config.DevinBridgeOrg{
				{Name: "org-a", OrgID: "org-aaa", APIKey: "devin-session-token$test-a"},
			},
		},
	}
	h := NewHandler(cfg, filepath.Join(t.TempDir(), "state.json"), Options{
		RetryAttempts:    1,
		RetryBackoff:     time.Millisecond,
		MinCreateGap:     -1,
		ListCacheTTL:     -1,
		ChatPollInterval: time.Millisecond,
		manualDispatch:   true,
	})
	t.Cleanup(h.Close)

	engine := gin.New()
	v1 := engine.Group("/v1", func(c *gin.Context) {
		c.Set("accessProvider", "test")
		c.Next()
	})
	h.Register(v1.Group("/devin"))
	v1.POST("/chat/completions", func(c *gin.Context) {
		raw, _ := c.GetRawData()
		h.ChatCompletions(c, raw)
	})
	return h, engine
}

func TestChatCompletionsJSONAndTeardownAndDowngrade(t *testing.T) {
	f := newFakeChatDevin(t, func(_ string, poll int, _ []string) (string, string, []string) {
		if poll == 1 {
			return "running", "working", nil
		}
		return "running", "waiting_for_user", []string{"Hello from Devin Free!"}
	})
	_, engine := newChatTestHandler(t, f.srv.URL)

	body := `{"model":"devin-free","reasoning_effort":"high","messages":[{"role":"user","content":"Say hi"}]}`
	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(body))
	rec := httptest.NewRecorder()
	engine.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200; body=%s", rec.Code, rec.Body.String())
	}
	if got := rec.Header().Get("X-Devin-Model-Label"); got != freeModelLabel {
		t.Fatalf("X-Devin-Model-Label = %q, want %q", got, freeModelLabel)
	}
	if got := rec.Header().Get("X-Devin-Reasoning-Effort"); got != "low" {
		t.Fatalf("X-Devin-Reasoning-Effort = %q, want low", got)
	}
	if got := rec.Header().Get("X-Devin-Reasoning-Downgraded"); got != "true" {
		t.Fatalf("X-Devin-Reasoning-Downgraded = %q, want true", got)
	}
	if notice := rec.Header().Get("X-Devin-Notice"); !strings.Contains(notice, "high") || !strings.Contains(notice, "low") {
		t.Fatalf("X-Devin-Notice = %q, want high->low notice", notice)
	}
	parsed := ojson.ParseBytes(rec.Body.Bytes())
	if got := parsed.Get("object").String(); got != "chat.completion" {
		t.Fatalf("object = %q, want chat.completion", got)
	}
	if got := parsed.Get("choices.0.message.content").String(); got != "Hello from Devin Free!" {
		t.Fatalf("content = %q, want Hello from Devin Free!", got)
	}
	if got := parsed.Get("choices.0.finish_reason").String(); got != "stop" {
		t.Fatalf("finish_reason = %q, want stop", got)
	}
	f.mu.Lock()
	termCount := len(f.terminated)
	f.mu.Unlock()
	if termCount != 1 {
		t.Fatalf("terminated = %d, want 1 (session must be torn down to free slot)", termCount)
	}
}

func TestChatCompletionsSSEStreamingAndUsage(t *testing.T) {
	f := newFakeChatDevin(t, func(_ string, poll int, _ []string) (string, string, []string) {
		if poll == 1 {
			return "running", "working", []string{"Part one"}
		}
		return "running", "finished", []string{"Part one", "Part two"}
	})
	_, engine := newChatTestHandler(t, f.srv.URL)

	body := `{"model":"devin-free","stream":true,"stream_options":{"include_usage":true},"messages":[{"role":"user","content":"Stream please"}]}`
	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(body))
	rec := httptest.NewRecorder()
	engine.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200; body=%s", rec.Code, rec.Body.String())
	}
	if ct := rec.Header().Get("Content-Type"); !strings.HasPrefix(ct, "text/event-stream") {
		t.Fatalf("Content-Type = %q, want text/event-stream", ct)
	}
	var assembled strings.Builder
	sawDone := false
	sawStop := false
	sawUsage := false
	for _, line := range strings.Split(rec.Body.String(), "\n") {
		if !strings.HasPrefix(line, "data: ") {
			continue
		}
		data := strings.TrimPrefix(line, "data: ")
		if data == "[DONE]" {
			sawDone = true
			continue
		}
		chunk := ojson.Parse(data)
		if delta := chunk.Get("choices.0.delta.content").String(); delta != "" {
			assembled.WriteString(delta)
		}
		if chunk.Get("choices.0.finish_reason").String() == "stop" {
			sawStop = true
		}
		if chunk.Get("usage.total_tokens").Int() > 0 {
			sawUsage = true
		}
	}
	if got := assembled.String(); got != "Part one\n\nPart two" {
		t.Fatalf("assembled SSE = %q, want %q", got, "Part one\n\nPart two")
	}
	if !sawDone || !sawStop || !sawUsage {
		t.Fatalf("SSE markers: done=%v stop=%v usage=%v; raw=%s", sawDone, sawStop, sawUsage, rec.Body.String())
	}
}

func TestChatCompletionsToolCallsAndKeepSession(t *testing.T) {
	f := newFakeChatDevin(t, func(_ string, _ int, userMsgs []string) (string, string, []string) {
		if len(userMsgs) == 1 {
			return "running", "waiting_for_user", []string{
				"```tool_call\n{\"name\": \"read_file\", \"arguments\": {\"path\": \"README.md\"}}\n```",
			}
		}
		return "running", "waiting_for_user", []string{
			"```tool_call\n{\"name\": \"read_file\", \"arguments\": {\"path\": \"README.md\"}}\n```",
			"README says hello.",
		}
	})
	_, engine := newChatTestHandler(t, f.srv.URL)

	// Turn 1: keep_session=true with tools returns tool_calls and X-Devin-Session-Id.
	body1 := `{"model":"devin-free","keep_session":true,"tools":[{"type":"function","function":{"name":"read_file","parameters":{"type":"object"}}}],"messages":[{"role":"user","content":"Read README.md"}]}`
	req1 := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(body1))
	rec1 := httptest.NewRecorder()
	engine.ServeHTTP(rec1, req1)
	if rec1.Code != http.StatusOK {
		t.Fatalf("turn 1 status = %d; body=%s", rec1.Code, rec1.Body.String())
	}
	sid := rec1.Header().Get("X-Devin-Session-Id")
	if !validSessionID(sid) {
		t.Fatalf("expected valid X-Devin-Session-Id, got %q", sid)
	}
	p1 := ojson.ParseBytes(rec1.Body.Bytes())
	if got := p1.Get("choices.0.finish_reason").String(); got != "tool_calls" {
		t.Fatalf("finish_reason = %q, want tool_calls", got)
	}
	if got := p1.Get("choices.0.message.tool_calls.0.function.name").String(); got != "read_file" {
		t.Fatalf("tool name = %q, want read_file", got)
	}
	f.mu.Lock()
	termAfter1 := len(f.terminated)
	f.mu.Unlock()
	if termAfter1 != 0 {
		t.Fatalf("keep_session=true should not terminate session, got %d", termAfter1)
	}

	// Turn 2: resume session with session_id (keep_session omitted/false); only the new assistant message is extracted and session is torn down.
	body2 := `{"model":"devin-free","session_id":"` + sid + `","messages":[{"role":"user","content":"Tool output: hello"}]}`
	req2 := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(body2))
	rec2 := httptest.NewRecorder()
	engine.ServeHTTP(rec2, req2)
	if rec2.Code != http.StatusOK {
		t.Fatalf("turn 2 status = %d; body=%s", rec2.Code, rec2.Body.String())
	}
	if got := ojson.GetBytes(rec2.Body.Bytes(), "choices.0.message.content").String(); got != "README says hello." {
		t.Fatalf("turn 2 content = %q, want README says hello.", got)
	}
	f.mu.Lock()
	termAfter2 := len(f.terminated)
	f.mu.Unlock()
	if termAfter2 != 1 {
		t.Fatalf("resumed session with keep_session=false should be torn down, got terminated=%d", termAfter2)
	}
}

func TestChatCompletionsStreamingHeadersRealServer(t *testing.T) {
	// M1 regression: real HTTP server must deliver X-Devin-* headers on SSE stream before first chunk.
	f := newFakeChatDevin(t, func(_ string, poll int, _ []string) (string, string, []string) {
		if poll == 1 {
			return "running", "working", nil
		}
		return "running", "waiting_for_user", []string{"Streamed reply"}
	})
	_, engine := newChatTestHandler(t, f.srv.URL)
	ts := httptest.NewServer(engine)
	t.Cleanup(ts.Close)

	body := `{"model":"devin-free","stream":true,"reasoning_effort":"high","keep_session":true,"messages":[{"role":"user","content":"Hello"}]}`
	resp, errReq := http.Post(ts.URL+"/v1/chat/completions", "application/json", strings.NewReader(body))
	if errReq != nil {
		t.Fatalf("POST: %v", errReq)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status = %d, want 200", resp.StatusCode)
	}
	if got := resp.Header.Get("X-Devin-Model-Label"); got != freeModelLabel {
		t.Fatalf("X-Devin-Model-Label = %q, want %q", got, freeModelLabel)
	}
	if got := resp.Header.Get("X-Devin-Reasoning-Effort"); got != "low" {
		t.Fatalf("X-Devin-Reasoning-Effort = %q, want low", got)
	}
	if got := resp.Header.Get("X-Devin-Reasoning-Downgraded"); got != "true" {
		t.Fatalf("X-Devin-Reasoning-Downgraded = %q, want true", got)
	}
	if notice := resp.Header.Get("X-Devin-Notice"); !strings.Contains(notice, "high") || !strings.Contains(notice, "low") {
		t.Fatalf("X-Devin-Notice = %q, want high->low notice", notice)
	}
	sid := resp.Header.Get("X-Devin-Session-Id")
	if !validSessionID(sid) {
		t.Fatalf("X-Devin-Session-Id = %q, want valid session id", sid)
	}
	var buf bytes.Buffer
	_, _ = buf.ReadFrom(resp.Body)
	if !strings.Contains(buf.String(), ": keep-alive") {
		t.Fatalf("expected SSE keep-alive comment while polling, got: %s", buf.String())
	}
	if !strings.Contains(buf.String(), "Streamed reply") {
		t.Fatalf("expected streamed reply in SSE body, got: %s", buf.String())
	}
}

func TestChatCompletionsResumeLaggingIdleAndBaselineFailure(t *testing.T) {
	// M2 regression: upstream keeps turn 1's idle state for one poll after POST .../messages.
	var mu sync.Mutex
	turn2Polls := 0
	failMessages := false

	f := &fakeChatDevin{
		sessions:  map[string]map[string]any{},
		messages:  map[string][]map[string]string{},
		pollCount: map[string]int{},
	}
	f.srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/toggleable-agent-versions":
			writeFakeJSON(w, http.StatusOK, map[string]any{
				"free_for_teams_eligible": true, "free_for_teams_active": 0, "free_for_teams_limit": 2, "free_for_teams_slot_devin_ids": []string{},
			})
		case r.Method == http.MethodPost && r.URL.Path == "/api/sessions":
			var body map[string]any
			_ = json.NewDecoder(r.Body).Decode(&body)
			id, _ := body["devin_id"].(string)
			bare := strings.TrimPrefix(id, "devin-")
			f.sessions[bare] = map[string]any{"session_id": bare, "status": "running", "status_detail": "waiting_for_user"}
			f.messages[bare] = []map[string]string{{"source": "user", "message": "turn 1"}, {"source": "devin", "message": "Turn 1 reply"}}
			writeFakeJSON(w, http.StatusOK, map[string]any{"devin_id": id, "is_new_session": true})
		case r.Method == http.MethodGet && strings.HasPrefix(r.URL.Path, "/v3/organizations/org-aaa/sessions/") && strings.HasSuffix(r.URL.Path, "/messages"):
			if failMessages {
				writeFakeJSON(w, http.StatusBadGateway, map[string]string{"detail": "upstream messages failed"})
				return
			}
			bare := strings.TrimSuffix(strings.TrimPrefix(r.URL.Path, "/v3/organizations/org-aaa/sessions/"), "/messages")
			writeFakeJSON(w, http.StatusOK, map[string]any{"items": f.messages[bare]})
		case r.Method == http.MethodPost && strings.HasPrefix(r.URL.Path, "/v3/organizations/org-aaa/sessions/") && strings.HasSuffix(r.URL.Path, "/messages"):
			bare := strings.TrimSuffix(strings.TrimPrefix(r.URL.Path, "/v3/organizations/org-aaa/sessions/"), "/messages")
			f.messages[bare] = append(f.messages[bare], map[string]string{"source": "user", "message": "turn 2"})
			// Deliberately leave status_detail = "waiting_for_user" to simulate stale idle state.
			writeFakeJSON(w, http.StatusOK, map[string]any{"ok": true})
		case r.Method == http.MethodDelete && strings.HasPrefix(r.URL.Path, "/v3/organizations/org-aaa/sessions/"):
			bare := strings.TrimPrefix(r.URL.Path, "/v3/organizations/org-aaa/sessions/")
			f.terminated = append(f.terminated, bare)
			writeFakeJSON(w, http.StatusOK, map[string]any{"status": "terminated"})
		case r.Method == http.MethodGet && strings.HasPrefix(r.URL.Path, "/v3/organizations/org-aaa/sessions/"):
			bare := strings.TrimPrefix(r.URL.Path, "/v3/organizations/org-aaa/sessions/")
			s := f.sessions[bare]
			if len(f.messages[bare]) >= 3 {
				turn2Polls++
				switch turn2Polls {
				case 1:
					// Still stale idle from turn 1.
					s["status_detail"] = "waiting_for_user"
				case 2:
					s["status_detail"] = "working"
				default:
					s["status_detail"] = "waiting_for_user"
					if len(f.messages[bare]) == 3 {
						f.messages[bare] = append(f.messages[bare], map[string]string{"source": "devin", "message": "Turn 2 reply"})
					}
				}
			}
			writeFakeJSON(w, http.StatusOK, s)
		default:
			writeFakeJSON(w, http.StatusNotFound, map[string]string{"detail": "no route"})
		}
	}))
	t.Cleanup(f.srv.Close)
	_, engine := newChatTestHandler(t, f.srv.URL)

	// Turn 1 with keep_session=true.
	rec1 := httptest.NewRecorder()
	engine.ServeHTTP(rec1, httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(`{"model":"devin-free","keep_session":true,"messages":[{"role":"user","content":"turn 1"}]}`)))
	if rec1.Code != http.StatusOK {
		t.Fatalf("turn 1 status = %d; body=%s", rec1.Code, rec1.Body.String())
	}
	sid := rec1.Header().Get("X-Devin-Session-Id")

	// Turn 2: must wait past stale idle and return Turn 2 reply.
	rec2 := httptest.NewRecorder()
	engine.ServeHTTP(rec2, httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(`{"model":"devin-free","keep_session":true,"session_id":"`+sid+`","messages":[{"role":"user","content":"turn 2"}]}`)))
	if rec2.Code != http.StatusOK {
		t.Fatalf("turn 2 status = %d, want 200; body=%s", rec2.Code, rec2.Body.String())
	}
	if got := ojson.GetBytes(rec2.Body.Bytes(), "choices.0.message.content").String(); got != "Turn 2 reply" {
		t.Fatalf("turn 2 content = %q, want Turn 2 reply", got)
	}

	// Turn 3: baseline message read fails -> must fail with 502 instead of falling back to 0.
	mu.Lock()
	failMessages = true
	mu.Unlock()
	rec3 := httptest.NewRecorder()
	engine.ServeHTTP(rec3, httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(`{"model":"devin-free","session_id":"`+sid+`","messages":[{"role":"user","content":"turn 3"}]}`)))
	if rec3.Code != http.StatusBadGateway {
		t.Fatalf("baseline failure status = %d, want 502; body=%s", rec3.Code, rec3.Body.String())
	}
}

func TestChatCompletionsRejectsNonBridgeSessionContinuation(t *testing.T) {
	// M3 regression: session_id known only to upstream org (e.g. billed session) must be rejected without calling POST .../messages.
	var mu sync.Mutex
	postMsgCalls := 0
	externalBare := "beef0000111122223333444455556666"
	externalID := "devin-" + externalBare

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/v3/organizations/org-aaa/sessions/"+externalBare:
			writeFakeJSON(w, http.StatusOK, map[string]any{"session_id": externalBare, "status": "running", "status_detail": "waiting_for_user"})
		case r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/messages"):
			postMsgCalls++
			writeFakeJSON(w, http.StatusOK, map[string]any{"ok": true})
		default:
			writeFakeJSON(w, http.StatusNotFound, map[string]string{"detail": "no route"})
		}
	}))
	t.Cleanup(srv.Close)
	_, engine := newChatTestHandler(t, srv.URL)

	body := `{"model":"devin-free","session_id":"` + externalID + `","messages":[{"role":"user","content":"Continue billed session"}]}`
	rec := httptest.NewRecorder()
	engine.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(body)))
	if rec.Code != http.StatusNotFound && rec.Code != http.StatusForbidden {
		t.Fatalf("non-bridge session_id status = %d, want 404 or 403; body=%s", rec.Code, rec.Body.String())
	}
	mu.Lock()
	msgs := postMsgCalls
	mu.Unlock()
	if msgs != 0 {
		t.Fatalf("POST .../messages called %d times, want 0", msgs)
	}
}

func TestChatPromptTruncationAndToolChoiceNone(t *testing.T) {
	// m1: preserve operator preamble, system prompt, and tool definitions; trim oldest turns and UTF-8 safely.
	oldTurn := strings.Repeat("α", 70000) // 140 KB UTF-8
	msgs := ojson.Parse(`[` +
		`{"role":"system","content":"KEEP_SYSTEM_PROMPT"},` +
		`{"role":"user","content":"` + oldTurn + `"},` +
		`{"role":"user","content":"LATEST_USER_TURN"}]`).Array()
	tools := ojson.Parse(`[{"type":"function","function":{"name":"my_tool","parameters":{"type":"object"}}}]`)
	prompt, latest, errPrompt := buildChatPrompt(msgs, tools, ojson.Parse(`"auto"`))
	if errPrompt != nil {
		t.Fatalf("buildChatPrompt error: %v", errPrompt)
	}
	if len(prompt) > maxPromptBytes {
		t.Fatalf("prompt len = %d > %d", len(prompt), maxPromptBytes)
	}
	if !strings.Contains(prompt, "KEEP_SYSTEM_PROMPT") || !strings.Contains(prompt, "my_tool") || !strings.Contains(prompt, "LATEST_USER_TURN") {
		t.Fatalf("prompt dropped system/tools/latest turn")
	}
	if latest != "LATEST_USER_TURN" {
		t.Fatalf("latest = %q, want LATEST_USER_TURN", latest)
	}

	// m1: single oversized turn is trimmed on a valid UTF-8 rune boundary.
	hugeSingle := strings.Repeat("β", 70000) // 140 KB UTF-8
	singleMsgs := ojson.Parse(`[{"role":"system","content":"SYS_KEEP"},{"role":"user","content":"` + hugeSingle + `"}]`).Array()
	promptSingle, _, errSingle := buildChatPrompt(singleMsgs, ojson.Result{}, ojson.Result{})
	if errSingle != nil {
		t.Fatalf("buildChatPrompt(single) error: %v", errSingle)
	}
	if len(promptSingle) > maxPromptBytes || !utf8.ValidString(promptSingle) {
		t.Fatalf("single turn trim invalid: len=%d validUTF8=%v", len(promptSingle), utf8.ValidString(promptSingle))
	}
	if !strings.Contains(promptSingle, "SYS_KEEP") {
		t.Fatalf("single turn trim dropped system prompt")
	}

	// m1: pinned system instructions exceeding maxPromptBytes return 400 context_length_exceeded.
	hugeSys := strings.Repeat("s", maxPromptBytes+100)
	sysMsgs := ojson.Parse(`[{"role":"system","content":"` + hugeSys + `"},{"role":"user","content":"hi"}]`).Array()
	_, _, errTooBig := buildChatPrompt(sysMsgs, ojson.Result{}, ojson.Result{})
	if errTooBig == nil || errTooBig.Status != http.StatusBadRequest || errTooBig.Code != "context_length_exceeded" {
		t.Fatalf("oversized system prompt = %+v, want 400 context_length_exceeded", errTooBig)
	}

	// N1: tool_choice:"none" must not parse tool_call blocks.
	f := newFakeChatDevin(t, func(_ string, _ int, _ []string) (string, string, []string) {
		return "running", "waiting_for_user", []string{"```tool_call\n{\"name\":\"read_file\",\"arguments\":{}}\n```"}
	})
	_, engine := newChatTestHandler(t, f.srv.URL)
	rec := httptest.NewRecorder()
	engine.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(
		`{"model":"devin-free","tool_choice":"none","tools":[{"type":"function","function":{"name":"read_file"}}],"messages":[{"role":"user","content":"hi"}]}`,
	)))
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d; body=%s", rec.Code, rec.Body.String())
	}
	if got := ojson.GetBytes(rec.Body.Bytes(), "choices.0.finish_reason").String(); got != "stop" {
		t.Fatalf("tool_choice=none finish_reason = %q, want stop", got)
	}
}

func TestChatCompletionsBoundedStaleIdleOnResume(t *testing.T) {
	// r2-m2: resumed turn that stays idle forever without working or new assistant reply
	// must fail with 502 after maxStaleIdlePolls instead of spinning indefinitely.
	var mu sync.Mutex
	polls := 0
	sessions := map[string]map[string]any{}
	messages := map[string][]map[string]string{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/toggleable-agent-versions":
			writeFakeJSON(w, http.StatusOK, map[string]any{
				"free_for_teams_eligible": true, "free_for_teams_active": 0, "free_for_teams_limit": 2, "free_for_teams_slot_devin_ids": []string{},
			})
		case r.Method == http.MethodPost && r.URL.Path == "/api/sessions":
			var body map[string]any
			_ = json.NewDecoder(r.Body).Decode(&body)
			id, _ := body["devin_id"].(string)
			bare := strings.TrimPrefix(id, "devin-")
			sessions[bare] = map[string]any{"session_id": bare, "status": "running", "status_detail": "waiting_for_user"}
			messages[bare] = []map[string]string{{"source": "user", "message": "t1"}, {"source": "devin", "message": "r1"}}
			writeFakeJSON(w, http.StatusOK, map[string]any{"devin_id": id, "is_new_session": true})
		case r.Method == http.MethodGet && strings.HasSuffix(r.URL.Path, "/messages"):
			bare := strings.TrimSuffix(strings.TrimPrefix(r.URL.Path, "/v3/organizations/org-aaa/sessions/"), "/messages")
			writeFakeJSON(w, http.StatusOK, map[string]any{"items": messages[bare]})
		case r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/messages"):
			bare := strings.TrimSuffix(strings.TrimPrefix(r.URL.Path, "/v3/organizations/org-aaa/sessions/"), "/messages")
			messages[bare] = append(messages[bare], map[string]string{"source": "user", "message": "t2"})
			writeFakeJSON(w, http.StatusOK, map[string]any{"ok": true})
		case r.Method == http.MethodDelete && strings.HasPrefix(r.URL.Path, "/v3/organizations/org-aaa/sessions/"):
			writeFakeJSON(w, http.StatusOK, map[string]any{"status": "terminated"})
		case r.Method == http.MethodGet && strings.HasPrefix(r.URL.Path, "/v3/organizations/org-aaa/sessions/"):
			bare := strings.TrimPrefix(r.URL.Path, "/v3/organizations/org-aaa/sessions/")
			if len(messages[bare]) >= 3 {
				polls++
			}
			writeFakeJSON(w, http.StatusOK, sessions[bare])
		default:
			writeFakeJSON(w, http.StatusNotFound, map[string]string{"detail": "no route"})
		}
	}))
	t.Cleanup(srv.Close)
	_, engine := newChatTestHandler(t, srv.URL)

	rec1 := httptest.NewRecorder()
	engine.ServeHTTP(rec1, httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(`{"model":"devin-free","keep_session":true,"messages":[{"role":"user","content":"t1"}]}`)))
	if rec1.Code != http.StatusOK {
		t.Fatalf("turn 1 = %d; body=%s", rec1.Code, rec1.Body.String())
	}
	sid := rec1.Header().Get("X-Devin-Session-Id")

	rec2 := httptest.NewRecorder()
	engine.ServeHTTP(rec2, httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(`{"model":"devin-free","session_id":"`+sid+`","messages":[{"role":"user","content":"t2"}]}`)))
	if rec2.Code != http.StatusBadGateway {
		t.Fatalf("stale idle resume status = %d, want 502; body=%s", rec2.Code, rec2.Body.String())
	}
	mu.Lock()
	gotPolls := polls
	mu.Unlock()
	if gotPolls != maxStaleIdlePolls {
		t.Fatalf("stale idle polls = %d, want %d", gotPolls, maxStaleIdlePolls)
	}
}

func TestChatCompletionsPollErrorCapReturnsRetryable5xx(t *testing.T) {
	// r2-m3 (m4): 5 consecutive upstream 5xx/429 poll errors return 502/503 with x-should-retry: true.
	var mu sync.Mutex
	pollCalls := 0
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/toggleable-agent-versions":
			writeFakeJSON(w, http.StatusOK, map[string]any{
				"free_for_teams_eligible": true, "free_for_teams_active": 0, "free_for_teams_limit": 2, "free_for_teams_slot_devin_ids": []string{},
			})
		case r.Method == http.MethodPost && r.URL.Path == "/api/sessions":
			var body map[string]any
			_ = json.NewDecoder(r.Body).Decode(&body)
			id, _ := body["devin_id"].(string)
			writeFakeJSON(w, http.StatusOK, map[string]any{"devin_id": id, "is_new_session": true})
		case r.Method == http.MethodDelete && strings.HasPrefix(r.URL.Path, "/v3/organizations/org-aaa/sessions/"):
			writeFakeJSON(w, http.StatusOK, map[string]any{"status": "terminated"})
		case r.Method == http.MethodGet && strings.HasPrefix(r.URL.Path, "/v3/organizations/org-aaa/sessions/"):
			pollCalls++
			writeFakeJSON(w, http.StatusServiceUnavailable, map[string]string{"detail": "upstream overloaded"})
		default:
			writeFakeJSON(w, http.StatusNotFound, map[string]string{"detail": "no route"})
		}
	}))
	t.Cleanup(srv.Close)
	_, engine := newChatTestHandler(t, srv.URL)

	rec := httptest.NewRecorder()
	engine.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(`{"model":"devin-free","messages":[{"role":"user","content":"hi"}]}`)))
	if rec.Code != http.StatusServiceUnavailable && rec.Code != http.StatusBadGateway {
		t.Fatalf("poll error cap status = %d, want 502 or 503; body=%s", rec.Code, rec.Body.String())
	}
	if got := rec.Header().Get("x-should-retry"); got != "true" {
		t.Fatalf("x-should-retry = %q, want true", got)
	}
	mu.Lock()
	gotCalls := pollCalls
	mu.Unlock()
	if gotCalls != maxConsecutivePollErrors {
		t.Fatalf("pollCalls = %d, want %d", gotCalls, maxConsecutivePollErrors)
	}
}

func TestChatCompletionsRejectsQueueCLISessionContinuation(t *testing.T) {
	// r2-m4: a session created via POST /v1/devin/sessions (CLI/queue origin) must not be
	// continuable or torn down through /v1/chat/completions.
	f := newFakeChatDevin(t, func(_ string, _ int, _ []string) (string, string, []string) {
		return "running", "waiting_for_user", []string{"queue reply"}
	})
	_, engine := newChatTestHandler(t, f.srv.URL)

	createRec := httptest.NewRecorder()
	engine.ServeHTTP(createRec, httptest.NewRequest(http.MethodPost, "/v1/devin/sessions", strings.NewReader(`{"prompt":"run repo task"}`)))
	if createRec.Code != http.StatusCreated {
		t.Fatalf("POST /v1/devin/sessions = %d; body=%s", createRec.Code, createRec.Body.String())
	}
	queueSID := ojson.GetBytes(createRec.Body.Bytes(), "session_id").String()
	if !validSessionID(queueSID) {
		t.Fatalf("invalid session_id: %q", queueSID)
	}

	chatRec := httptest.NewRecorder()
	engine.ServeHTTP(chatRec, httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(
		`{"model":"devin-free","session_id":"`+queueSID+`","messages":[{"role":"user","content":"hijack queue task"}]}`,
	)))
	if chatRec.Code != http.StatusNotFound {
		t.Fatalf("chat continuation of queue session status = %d, want 404; body=%s", chatRec.Code, chatRec.Body.String())
	}
	f.mu.Lock()
	termCount := len(f.terminated)
	msgCount := len(f.messages[strings.TrimPrefix(queueSID, "devin-")])
	f.mu.Unlock()
	if termCount != 0 {
		t.Fatalf("queue session was terminated by chat call: %d", termCount)
	}
	if msgCount != 1 {
		t.Fatalf("queue session message count = %d, want 1 (initial prompt only)", msgCount)
	}
}

func TestChatHandlesModelGatedOnFreeOnly(t *testing.T) {
	// m7: HandlesChatModel and ChatModels must be false/empty when FreeOnly is false.
	f := newFakeChatDevin(t, nil)
	h, _ := newChatTestHandler(t, f.srv.URL)
	if !h.HandlesChatModel("devin-free") || len(h.ChatModels()) != 1 {
		t.Fatalf("expected chat model enabled when FreeOnly=true")
	}
	cfg := &config.Config{
		DevinBridge: config.DevinBridgeConfig{
			Enabled:  true,
			FreeOnly: false,
			Orgs:     []config.DevinBridgeOrg{{Name: "org-a", OrgID: "org-aaa", APIKey: "key-a"}},
		},
	}
	h.UpdateConfig(cfg)
	if h.HandlesChatModel("devin-free") || len(h.ChatModels()) != 0 {
		t.Fatalf("expected chat model disabled when FreeOnly=false")
	}
}

func TestChatCompletionsRefusalStopsOrgAndHaltReturns503(t *testing.T) {
	f := newFakeChatDevin(t, nil)
	f.refuseCreate = true
	h, engine := newChatTestHandler(t, f.srv.URL)

	body := `{"model":"devin-free","messages":[{"role":"user","content":"hello"}]}`
	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", bytes.NewBufferString(body))
	rec := httptest.NewRecorder()
	engine.ServeHTTP(rec, req)
	if rec.Code != http.StatusForbidden {
		t.Fatalf("refusal status = %d, want 403; body=%s", rec.Code, rec.Body.String())
	}
	if got := ojson.GetBytes(rec.Body.Bytes(), "error.type").String(); got != "permission_error" {
		t.Fatalf("error.type = %q, want permission_error", got)
	}
	// Org must be stopped on first refusal.
	status := h.bridge.OrgsStatus(context.Background())
	if !status["org-a"].Stopped {
		t.Fatalf("expected org-a stopped after chat refusal, got %+v", status["org-a"])
	}

	// Global kill switch returns 503 OpenAI server_error.
	h.bridge.Halt("operator stop")
	req2 := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", bytes.NewBufferString(body))
	rec2 := httptest.NewRecorder()
	engine.ServeHTTP(rec2, req2)
	if rec2.Code != http.StatusServiceUnavailable {
		t.Fatalf("halted status = %d, want 503; body=%s", rec2.Code, rec2.Body.String())
	}
	if got := rec2.Header().Get("x-should-retry"); got != "true" {
		t.Fatalf("x-should-retry = %q, want true", got)
	}
}
