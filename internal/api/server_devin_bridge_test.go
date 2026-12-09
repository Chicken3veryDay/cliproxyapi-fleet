package api

import (
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/MoeForge/moego/ojson"
	proxyconfig "github.com/router-for-me/CLIProxyAPI/v8/internal/config"
	sdkconfig "github.com/router-for-me/CLIProxyAPI/v8/sdk/config"
)

func TestDevinBridgeRoutesUseProxyAuth(t *testing.T) {
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"sessions":[{"session_id":"devin-aaaa0001","status_enum":"blocked"},{"session_id":"devin-aaaa0002","status_enum":"working"}]}`))
	}))
	defer upstream.Close()

	// The org is full, so the queued ticket below never dispatches; every URL
	// points at the fake so nothing reaches Devin or a local Chrome.
	server := newTestServerWithConfig(t, &proxyconfig.Config{
		SDKConfig: sdkconfig.SDKConfig{APIKeys: []string{"test-key"}},
		DevinBridge: proxyconfig.DevinBridgeConfig{
			Enabled:         true,
			BaseURL:         upstream.URL,
			WebappBaseURL:   upstream.URL,
			CDPURL:          "http://127.0.0.1:1",
			WebappUserAgent: "test-agent",
			Orgs:            []proxyconfig.DevinBridgeOrg{{Name: "org-a", OrgID: "org-aaa", APIKey: "devin-key"}},
		},
	})
	t.Cleanup(server.devinBridgeHandler.Close)

	for _, auth := range []string{"", "Bearer wrong-key"} {
		req := httptest.NewRequest(http.MethodGet, "/v1/devin/orgs", nil)
		if auth != "" {
			req.Header.Set("Authorization", auth)
		}
		rec := httptest.NewRecorder()
		server.engine.ServeHTTP(rec, req)
		if rec.Code != http.StatusUnauthorized {
			t.Fatalf("auth %q: status = %d, want 401", auth, rec.Code)
		}
	}

	req := httptest.NewRequest(http.MethodGet, "/v1/devin/orgs", nil)
	req.Header.Set("Authorization", "Bearer test-key")
	rec := httptest.NewRecorder()
	server.engine.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200; body=%s", rec.Code, rec.Body.String())
	}
	if active, free := ojson.GetBytes(rec.Body.Bytes(), "org-a.active").Int(), ojson.GetBytes(rec.Body.Bytes(), "org-a.free"); active != 2 || !free.Exists() || free.Int() != 0 {
		t.Fatalf("org-a active=%d free=%s, want 2 and 0; body=%s", active, free.Raw, rec.Body.String())
	}

	// The default state file lives next to the config file.
	stateFile := filepath.Join(filepath.Dir(server.configFilePath), "devin-bridge.json")
	enqueue := httptest.NewRequest(http.MethodPost, "/v1/devin/sessions", strings.NewReader(`{"prompt":"later","queue":true}`))
	enqueue.Header.Set("Authorization", "Bearer test-key")
	rec = httptest.NewRecorder()
	server.engine.ServeHTTP(rec, enqueue)
	if rec.Code != http.StatusAccepted {
		t.Fatalf("enqueue status = %d; body=%s", rec.Code, rec.Body.String())
	}
	if _, errStat := os.Stat(stateFile); errStat != nil {
		t.Fatalf("state file next to config: %v", errStat)
	}
}

func TestDevinBridgeRefusesAProxyWithoutClientKeys(t *testing.T) {
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		t.Errorf("Devin was called: %s %s", r.Method, r.URL.Path)
	}))
	defer upstream.Close()

	// No access.api-keys: the proxy's auth middleware lets everything through,
	// so the bridge itself must refuse.
	server := newTestServerWithConfig(t, &proxyconfig.Config{
		DevinBridge: proxyconfig.DevinBridgeConfig{
			Enabled:         true,
			BaseURL:         upstream.URL,
			WebappBaseURL:   upstream.URL,
			CDPURL:          "http://127.0.0.1:1",
			WebappUserAgent: "test-agent",
			Orgs:            []proxyconfig.DevinBridgeOrg{{Name: "org-a", OrgID: "org-aaa", APIKey: "devin-key"}},
		},
	})
	t.Cleanup(server.devinBridgeHandler.Close)
	req := httptest.NewRequest(http.MethodPost, "/v1/devin/sessions", strings.NewReader(`{"prompt":"x"}`))
	rec := httptest.NewRecorder()
	server.engine.ServeHTTP(rec, req)
	if rec.Code != http.StatusForbidden {
		t.Fatalf("status = %d, want 403; body=%s", rec.Code, rec.Body.String())
	}
}

func TestDevinBridgeOpenAIChatAndModelsIntegration(t *testing.T) {
	var terminated int
	var poll int
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.URL.Path == "/toggleable-agent-versions":
			_, _ = w.Write([]byte(`{"free_for_teams_eligible":true,"free_for_teams_active":0,"free_for_teams_limit":2,"free_for_teams_slot_devin_ids":[]}`))
		case r.Method == http.MethodPost && r.URL.Path == "/api/sessions":
			body := ojson.ParseBytes(mustReadAll(t, r))
			id := body.Get("devin_id").String()
			_, _ = w.Write([]byte(`{"devin_id":"` + id + `","is_new_session":true}`))
		case r.Method == http.MethodGet && strings.HasSuffix(r.URL.Path, "/messages"):
			_, _ = w.Write([]byte(`{"items":[{"source":"user","message":"hi"},{"source":"devin","message":"hello via hub"}]}`))
		case r.Method == http.MethodDelete && strings.Contains(r.URL.Path, "/v3/organizations/org-aaa/sessions/"):
			terminated++
			_, _ = w.Write([]byte(`{"status":"terminated"}`))
		case r.Method == http.MethodGet && strings.Contains(r.URL.Path, "/v3/organizations/org-aaa/sessions/"):
			poll++
			_, _ = w.Write([]byte(`{"session_id":"abc","status":"running","status_detail":"waiting_for_user"}`))
		default:
			w.WriteHeader(http.StatusNotFound)
			_, _ = w.Write([]byte(`{"detail":"not found"}`))
		}
	}))
	defer upstream.Close()

	server := newTestServerWithConfig(t, &proxyconfig.Config{
		SDKConfig: sdkconfig.SDKConfig{APIKeys: []string{"test-key"}},
		DevinBridge: proxyconfig.DevinBridgeConfig{
			Enabled:         true,
			FreeOnly:        true,
			BaseURL:         upstream.URL,
			WebappBaseURL:   upstream.URL,
			WebappToken:     "auth1_integration_test_token_12345",
			CDPURL:          "none",
			WebappUserAgent: "test-agent",
			Orgs:            []proxyconfig.DevinBridgeOrg{{Name: "org-a", OrgID: "org-aaa", APIKey: "devin-session-token$test-a"}},
		},
	})
	t.Cleanup(server.devinBridgeHandler.Close)

	// GET /v1/models must expose devin-free.
	modelsReq := httptest.NewRequest(http.MethodGet, "/v1/models", nil)
	modelsReq.Header.Set("Authorization", "Bearer test-key")
	modelsRec := httptest.NewRecorder()
	server.engine.ServeHTTP(modelsRec, modelsReq)
	if modelsRec.Code != http.StatusOK {
		t.Fatalf("GET /v1/models status = %d; body=%s", modelsRec.Code, modelsRec.Body.String())
	}
	foundDevinFree := false
	for _, item := range ojson.GetBytes(modelsRec.Body.Bytes(), "data").Array() {
		if item.Get("id").String() == "devin-free" {
			foundDevinFree = true
		}
	}
	if !foundDevinFree {
		t.Fatalf("GET /v1/models missing devin-free: %s", modelsRec.Body.String())
	}

	// POST /v1/chat/completions for devin-free routes through devinBridgeHandler.
	chatReq := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(`{"model":"devin-free","reasoning_effort":"high","messages":[{"role":"user","content":"hi"}]}`))
	chatReq.Header.Set("Authorization", "Bearer test-key")
	chatRec := httptest.NewRecorder()
	server.engine.ServeHTTP(chatRec, chatReq)
	if chatRec.Code != http.StatusOK {
		t.Fatalf("POST /v1/chat/completions status = %d; body=%s", chatRec.Code, chatRec.Body.String())
	}
	if got := ojson.GetBytes(chatRec.Body.Bytes(), "choices.0.message.content").String(); got != "hello via hub" {
		t.Fatalf("content = %q, want hello via hub", got)
	}
	if got := chatRec.Header().Get("X-Devin-Reasoning-Effort"); got != "low" {
		t.Fatalf("X-Devin-Reasoning-Effort = %q, want low", got)
	}
	if got := chatRec.Header().Get("X-Devin-Reasoning-Downgraded"); got != "true" {
		t.Fatalf("X-Devin-Reasoning-Downgraded = %q, want true", got)
	}
	if terminated != 1 || poll < 1 {
		t.Fatalf("expected 1 teardown and >=1 poll, got terminated=%d poll=%d", terminated, poll)
	}
}

type partialErrorReader struct {
	part1 string
	part2 string
	step  int
}

func (r *partialErrorReader) Read(p []byte) (int, error) {
	switch r.step {
	case 0:
		r.step++
		n := copy(p, r.part1)
		return n, nil
	case 1:
		r.step++
		return 0, errors.New("transient peek read error")
	case 2:
		r.step++
		n := copy(p, r.part2)
		return n, io.EOF
	default:
		return 0, io.EOF
	}
}

func (r *partialErrorReader) Close() error { return nil }

func TestDevinBridgeChatPeekReadErrorRestoresBody(t *testing.T) {
	// m9 regression: if peeking c.Request.Body hits an io.ReadAll error after
	// consuming partial bytes, c.Request.Body must be restored with MultiReader
	// so downstream openaiHandler receives the already-read prefix.
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusNotFound)
	}))
	defer upstream.Close()

	server := newTestServerWithConfig(t, &proxyconfig.Config{
		SDKConfig: sdkconfig.SDKConfig{APIKeys: []string{"test-key"}},
		DevinBridge: proxyconfig.DevinBridgeConfig{
			Enabled:         true,
			FreeOnly:        true,
			BaseURL:         upstream.URL,
			WebappBaseURL:   upstream.URL,
			WebappToken:     "auth1_peek_test_token_1234567890",
			CDPURL:          "none",
			WebappUserAgent: "test-agent",
			Orgs:            []proxyconfig.DevinBridgeOrg{{Name: "org-a", OrgID: "org-aaa", APIKey: "devin-session-token$test-a"}},
		},
	})
	t.Cleanup(server.devinBridgeHandler.Close)

	bodyReader := &partialErrorReader{
		part1: `{"model":"nonexistent-peek-model",`,
		part2: `"messages":[{"role":"user","content":"hi"}]}`,
	}
	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", bodyReader)
	req.Header.Set("Authorization", "Bearer test-key")
	req.Header.Set("Content-Type", "application/json")
	rec := httptest.NewRecorder()
	server.engine.ServeHTTP(rec, req)

	// If the prefix was restored, openaiHandler parses the complete JSON and
	// reports unknown provider/model for nonexistent-peek-model rather than failing
	// with a malformed JSON error on part2 alone.
	if !strings.Contains(rec.Body.String(), "nonexistent-peek-model") {
		t.Fatalf("restored body was not passed to downstream handler: status=%d body=%s", rec.Code, rec.Body.String())
	}
}

func TestDevinBridgeSWELowAutoRerouteAndFallthrough(t *testing.T) {
	// m10 regression:
	// 1) SWE 2.1 low variants auto-reroute to devin-free when bridge is enabled/free-only/open.
	// 2) SWE 2.1 high/max/unspecified do NOT reroute (fall through to standard handler).
	// 3) SWE 2.1 low falls through cleanly when bridge is halted, full, disabled, or free-only:false.
	freeActive := 0
	creates := 0
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.URL.Path == "/toggleable-agent-versions":
			_, _ = w.Write([]byte(`{"free_for_teams_eligible":true,"free_for_teams_active":` + string(rune('0'+freeActive)) + `,"free_for_teams_limit":2,"free_for_teams_slot_devin_ids":[]}`))
		case r.Method == http.MethodPost && r.URL.Path == "/api/sessions":
			creates++
			body := ojson.ParseBytes(mustReadAll(t, r))
			id := body.Get("devin_id").String()
			_, _ = w.Write([]byte(`{"devin_id":"` + id + `","is_new_session":true}`))
		case r.Method == http.MethodGet && strings.HasSuffix(r.URL.Path, "/messages"):
			_, _ = w.Write([]byte(`{"items":[{"source":"user","message":"hi"},{"source":"devin","message":"hello from free swe-low"}]}`))
		case r.Method == http.MethodDelete && strings.Contains(r.URL.Path, "/v3/organizations/org-aaa/sessions/"):
			_, _ = w.Write([]byte(`{"status":"terminated"}`))
		case r.Method == http.MethodGet && strings.Contains(r.URL.Path, "/v3/organizations/org-aaa/sessions/"):
			_, _ = w.Write([]byte(`{"session_id":"abc","status":"running","status_detail":"waiting_for_user"}`))
		default:
			w.WriteHeader(http.StatusNotFound)
			_, _ = w.Write([]byte(`{"detail":"not found"}`))
		}
	}))
	defer upstream.Close()

	newServer := func(enabled, freeOnly bool) *Server {
		srv := newTestServerWithConfig(t, &proxyconfig.Config{
			SDKConfig: sdkconfig.SDKConfig{APIKeys: []string{"test-key"}},
			DevinBridge: proxyconfig.DevinBridgeConfig{
				Enabled:         enabled,
				FreeOnly:        freeOnly,
				BaseURL:         upstream.URL,
				WebappBaseURL:   upstream.URL,
				WebappToken:     "auth1_m10_test_token_1234567890",
				CDPURL:          "none",
				WebappUserAgent: "test-agent",
				Orgs:            []proxyconfig.DevinBridgeOrg{{Name: "org-a", OrgID: "org-aaa", APIKey: "devin-session-token$test-a"}},
			},
		})
		t.Cleanup(srv.devinBridgeHandler.Close)
		return srv
	}

	doChat := func(srv *Server, payload string) *httptest.ResponseRecorder {
		req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(payload))
		req.Header.Set("Authorization", "Bearer test-key")
		req.Header.Set("Content-Type", "application/json")
		rec := httptest.NewRecorder()
		srv.engine.ServeHTTP(rec, req)
		return rec
	}

	// 1. SWE 2.1 low forms auto-reroute to devin-free.
	srv := newServer(true, true)
	for _, payload := range []string{
		`{"model":"devin/swe-2-1","reasoning_effort":"low","messages":[{"role":"user","content":"hi"}]}`,
		`{"model":"swe-2-1","reasoning_effort":"low","messages":[{"role":"user","content":"hi"}]}`,
		`{"model":"devin/swe-2-1(low)","messages":[{"role":"user","content":"hi"}]}`,
		`{"model":"swe-2-1-low","messages":[{"role":"user","content":"hi"}]}`,
	} {
		rec := doChat(srv, payload)
		if rec.Code != http.StatusOK {
			t.Fatalf("SWE low payload %s: status=%d want 200; body=%s", payload, rec.Code, rec.Body.String())
		}
		if got := ojson.GetBytes(rec.Body.Bytes(), "model").String(); got != "devin-free" {
			t.Fatalf("SWE low payload %s: model=%q want devin-free", payload, got)
		}
		if got := ojson.GetBytes(rec.Body.Bytes(), "choices.0.message.content").String(); got != "hello from free swe-low" {
			t.Fatalf("SWE low payload %s: content=%q", payload, got)
		}
		if got := rec.Header().Get("X-Devin-Model-Label"); got != "Free (powered by SWE 2.1)" {
			t.Fatalf("X-Devin-Model-Label=%q want Free (powered by SWE 2.1)", got)
		}
		if got := rec.Header().Get("X-Devin-Reasoning-Effort"); got != "low" {
			t.Fatalf("X-Devin-Reasoning-Effort=%q want low", got)
		}
		if got := rec.Header().Get("X-Devin-Reasoning-Downgraded"); got != "" {
			t.Fatalf("X-Devin-Reasoning-Downgraded=%q want empty (low is equivalent to Free)", got)
		}
	}
	createsAfterLow := creates
	if createsAfterLow != 4 {
		t.Fatalf("creates=%d want 4", createsAfterLow)
	}

	assertFellThrough := func(label string, rec *httptest.ResponseRecorder, wantModel string) {
		t.Helper()
		for k := range rec.Header() {
			if strings.HasPrefix(strings.ToLower(k), "x-devin-") {
				t.Fatalf("%s: unexpected bridge header %s=%q", label, k, rec.Header().Get(k))
			}
		}
		if rec.Code == http.StatusOK && ojson.GetBytes(rec.Body.Bytes(), "model").String() == "devin-free" {
			t.Fatalf("%s: unexpectedly served by devin-free", label)
		}
		if !strings.Contains(rec.Body.String(), wantModel) {
			t.Fatalf("%s: standard handler did not receive original body (missing %q): status=%d body=%s", label, wantModel, rec.Code, rec.Body.String())
		}
	}

	// 2. SWE 2.1 high/max/unspecified must NOT reroute to devin-free.
	for _, tc := range []struct {
		payload   string
		wantModel string
	}{
		{`{"model":"devin/swe-2-1","reasoning_effort":"high","messages":[{"role":"user","content":"hi"}]}`, "devin/swe-2-1"},
		{`{"model":"devin/swe-2-1","reasoning_effort":"max","messages":[{"role":"user","content":"hi"}]}`, "devin/swe-2-1"},
		{`{"model":"devin/swe-2-1(high)","messages":[{"role":"user","content":"hi"}]}`, "devin/swe-2-1"},
		{`{"model":"devin/swe-2-1","messages":[{"role":"user","content":"hi"}]}`, "devin/swe-2-1"},
	} {
		rec := doChat(srv, tc.payload)
		assertFellThrough("non-low "+tc.payload, rec, tc.wantModel)
	}
	if creates != createsAfterLow {
		t.Fatalf("non-low SWE requests triggered %d bridge creates, want 0", creates-createsAfterLow)
	}

	// 3a. Bridge full (2/2 Free slots in use) -> SWE 2.1 low falls through to standard handler.
	freeActive = 2
	recFull := doChat(srv, `{"model":"devin/swe-2-1","reasoning_effort":"low","messages":[{"role":"user","content":"hi"}]}`)
	assertFellThrough("full-bridge", recFull, "devin/swe-2-1")
	freeActive = 0

	// 3b. Bridge halted -> SWE 2.1 low falls through to standard handler.
	haltReq := httptest.NewRequest(http.MethodPost, "/v1/devin/halt", strings.NewReader(`{"reason":"test"}`))
	haltReq.Header.Set("Authorization", "Bearer test-key")
	srv.engine.ServeHTTP(httptest.NewRecorder(), haltReq)
	recHalted := doChat(srv, `{"model":"devin/swe-2-1","reasoning_effort":"low","messages":[{"role":"user","content":"hi"}]}`)
	assertFellThrough("halted-bridge", recHalted, "devin/swe-2-1")

	// 3c. Bridge disabled or free-only:false -> SWE 2.1 low falls through.
	for _, tc := range []struct {
		name     string
		enabled  bool
		freeOnly bool
	}{
		{"disabled", false, true},
		{"free-only-false", true, false},
	} {
		s := newServer(tc.enabled, tc.freeOnly)
		rec := doChat(s, `{"model":"devin/swe-2-1","reasoning_effort":"low","messages":[{"role":"user","content":"hi"}]}`)
		assertFellThrough(tc.name, rec, "devin/swe-2-1")
	}
	if creates != createsAfterLow {
		t.Fatalf("fallthrough cases triggered %d bridge creates, want 0", creates-createsAfterLow)
	}
}

func TestDevinBridgeSWELowPreCreateFallthrough(t *testing.T) {
	// r4-M1 regressions:
	// P1: open Free slot + missing webapp token -> SWE 2.1 low falls through cleanly
	//     to standard handler (non-streaming and streaming), while direct devin-free
	//     still returns the bridge's own 503 error.
	// P2: two concurrent SWE 2.1 low requests with 1 Free slot and slow webapp POST
	//     -> one succeeds on devin-free, the other falls through to standard handler
	//     with original body intact and no X-Devin-* headers.
	assertFellThrough := func(label string, rec *httptest.ResponseRecorder, wantModel string) {
		t.Helper()
		for k := range rec.Header() {
			if strings.HasPrefix(strings.ToLower(k), "x-devin-") {
				t.Fatalf("%s: unexpected bridge header %s=%q", label, k, rec.Header().Get(k))
			}
		}
		if rec.Code == http.StatusOK && ojson.GetBytes(rec.Body.Bytes(), "model").String() == "devin-free" {
			t.Fatalf("%s: unexpectedly served by devin-free", label)
		}
		if !strings.Contains(rec.Body.String(), wantModel) {
			t.Fatalf("%s: standard handler did not receive original body (missing %q): status=%d body=%s", label, wantModel, rec.Code, rec.Body.String())
		}
	}

	t.Run("P1_missing_webapp_token", func(t *testing.T) {
		var posts int
		upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			switch {
			case r.URL.Path == "/toggleable-agent-versions":
				_, _ = w.Write([]byte(`{"free_for_teams_eligible":true,"free_for_teams_active":0,"free_for_teams_limit":2,"free_for_teams_slot_devin_ids":[]}`))
			case r.Method == http.MethodPost && r.URL.Path == "/api/sessions":
				posts++
				w.WriteHeader(http.StatusUnauthorized)
				_, _ = w.Write([]byte(`{"detail":"unauthorized"}`))
			default:
				w.WriteHeader(http.StatusNotFound)
				_, _ = w.Write([]byte(`{"detail":"not found"}`))
			}
		}))
		defer upstream.Close()

		srv := newTestServerWithConfig(t, &proxyconfig.Config{
			SDKConfig: sdkconfig.SDKConfig{APIKeys: []string{"test-key"}},
			DevinBridge: proxyconfig.DevinBridgeConfig{
				Enabled:         true,
				FreeOnly:        true,
				BaseURL:         upstream.URL,
				WebappBaseURL:   upstream.URL,
				WebappToken:     "",
				LocalStorageDir: t.TempDir(),
				CDPURL:          "none",
				WebappUserAgent: "test-agent",
				Orgs:            []proxyconfig.DevinBridgeOrg{{Name: "org-a", OrgID: "org-aaa", APIKey: "devin-session-token$test-a"}},
			},
		})
		t.Cleanup(srv.devinBridgeHandler.Close)

		for _, payload := range []string{
			`{"model":"devin/swe-2-1","reasoning_effort":"low","messages":[{"role":"user","content":"hi"}]}`,
			`{"model":"devin/swe-2-1","reasoning_effort":"low","stream":true,"messages":[{"role":"user","content":"hi"}]}`,
		} {
			req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(payload))
			req.Header.Set("Authorization", "Bearer test-key")
			req.Header.Set("Content-Type", "application/json")
			rec := httptest.NewRecorder()
			srv.engine.ServeHTTP(rec, req)
			assertFellThrough("P1 "+payload, rec, "devin/swe-2-1")
		}

		// Direct model:"devin-free" still receives the bridge's own 503 error.
		directReq := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(`{"model":"devin-free","messages":[{"role":"user","content":"hi"}]}`))
		directReq.Header.Set("Authorization", "Bearer test-key")
		directReq.Header.Set("Content-Type", "application/json")
		directRec := httptest.NewRecorder()
		srv.engine.ServeHTTP(directRec, directReq)
		if directRec.Code != http.StatusServiceUnavailable {
			t.Fatalf("direct devin-free status=%d, want 503; body=%s", directRec.Code, directRec.Body.String())
		}
		if posts != 0 {
			t.Fatalf("webapp POST count=%d, want 0", posts)
		}
	})

	t.Run("P2_concurrent_single_slot_race", func(t *testing.T) {
		var mu sync.Mutex
		freeActive := 0
		posts := 0
		postStarted := make(chan struct{})
		releasePost := make(chan struct{})
		var startOnce sync.Once

		upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			switch {
			case r.URL.Path == "/toggleable-agent-versions":
				mu.Lock()
				active := freeActive
				mu.Unlock()
				_, _ = w.Write([]byte(`{"free_for_teams_eligible":true,"free_for_teams_active":` + string(rune('0'+active)) + `,"free_for_teams_limit":1,"free_for_teams_slot_devin_ids":[]}`))
			case r.Method == http.MethodPost && r.URL.Path == "/api/sessions":
				mu.Lock()
				posts++
				freeActive = 1
				mu.Unlock()
				startOnce.Do(func() { close(postStarted) })
				select {
				case <-releasePost:
				case <-time.After(5 * time.Second):
				}
				body := ojson.ParseBytes(mustReadAll(t, r))
				id := body.Get("devin_id").String()
				_, _ = w.Write([]byte(`{"devin_id":"` + id + `","is_new_session":true}`))
			case r.Method == http.MethodGet && strings.HasSuffix(r.URL.Path, "/messages"):
				_, _ = w.Write([]byte(`{"items":[{"source":"user","message":"hi"},{"source":"devin","message":"winner reply"}]}`))
			case r.Method == http.MethodDelete && strings.Contains(r.URL.Path, "/v3/organizations/org-aaa/sessions/"):
				mu.Lock()
				freeActive = 0
				mu.Unlock()
				_, _ = w.Write([]byte(`{"status":"terminated"}`))
			case r.Method == http.MethodGet && strings.Contains(r.URL.Path, "/v3/organizations/org-aaa/sessions/"):
				_, _ = w.Write([]byte(`{"session_id":"abc","status":"running","status_detail":"waiting_for_user"}`))
			default:
				w.WriteHeader(http.StatusNotFound)
				_, _ = w.Write([]byte(`{"detail":"not found"}`))
			}
		}))
		defer upstream.Close()

		srv := newTestServerWithConfig(t, &proxyconfig.Config{
			SDKConfig: sdkconfig.SDKConfig{APIKeys: []string{"test-key"}},
			DevinBridge: proxyconfig.DevinBridgeConfig{
				Enabled:           true,
				FreeOnly:          true,
				MaxSessionsPerOrg: 1,
				BaseURL:           upstream.URL,
				WebappBaseURL:     upstream.URL,
				WebappToken:       "auth1_p2_race_test_token_1234567890",
				CDPURL:            "none",
				WebappUserAgent:   "test-agent",
				Orgs:              []proxyconfig.DevinBridgeOrg{{Name: "org-a", OrgID: "org-aaa", APIKey: "devin-session-token$test-a"}},
			},
		})
		t.Cleanup(srv.devinBridgeHandler.Close)

		payload := `{"model":"devin/swe-2-1","reasoning_effort":"low","messages":[{"role":"user","content":"hi"}]}`
		doReq := func() *httptest.ResponseRecorder {
			req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(payload))
			req.Header.Set("Authorization", "Bearer test-key")
			req.Header.Set("Content-Type", "application/json")
			rec := httptest.NewRecorder()
			srv.engine.ServeHTTP(rec, req)
			return rec
		}

		rec1Ch := make(chan *httptest.ResponseRecorder, 1)
		go func() {
			rec1Ch <- doReq()
		}()

		select {
		case <-postStarted:
		case <-time.After(5 * time.Second):
			t.Fatal("timed out waiting for first SWE low request to start webapp POST")
		}

		// Second concurrent request arrives while the single Free slot is held in-flight.
		rec2 := doReq()
		close(releasePost)
		rec1 := <-rec1Ch

		if rec1.Code != http.StatusOK || ojson.GetBytes(rec1.Body.Bytes(), "model").String() != "devin-free" {
			t.Fatalf("req1 status=%d model=%q, want 200 devin-free; body=%s", rec1.Code, ojson.GetBytes(rec1.Body.Bytes(), "model").String(), rec1.Body.String())
		}
		assertFellThrough("P2_second_concurrent_req", rec2, "devin/swe-2-1")

		mu.Lock()
		gotPosts := posts
		mu.Unlock()
		if gotPosts != 1 {
			t.Fatalf("webapp POST count=%d, want 1", gotPosts)
		}
	})
}

func mustReadAll(t *testing.T, r *http.Request) []byte {
	t.Helper()
	var buf strings.Builder
	defer func() { _ = r.Body.Close() }()
	chunk := make([]byte, 4096)
	for {
		n, err := r.Body.Read(chunk)
		if n > 0 {
			buf.Write(chunk[:n])
		}
		if err != nil {
			break
		}
	}
	return []byte(buf.String())
}
