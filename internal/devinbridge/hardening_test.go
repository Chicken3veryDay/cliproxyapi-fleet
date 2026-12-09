package devinbridge

import (
	"bytes"
	"context"
	"encoding/binary"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/MoeForge/moego/json"
	"github.com/MoeForge/moego/ojson"
	"github.com/gin-gonic/gin"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/config"
)

func newHardeningBridge(t *testing.T, cfg config.DevinBridgeConfig, statePath string, now func() time.Time) *Bridge {
	t.Helper()
	b, err := New(cfg, "", statePath, Options{
		RetryAttempts:  2,
		RetryBackoff:   time.Millisecond,
		MinCreateGap:   -1,
		ListCacheTTL:   -1,
		Now:            now,
		manualDispatch: true,
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	t.Cleanup(b.Close)
	return b
}

func TestFreeOnlyEnforcesFreeModeAndRejectsBilled(t *testing.T) {
	f := newFakeDevin(t)
	cfg := f.bridgeConfig()
	cfg.FreeOnly = true
	cfg.CDPURL = "none"
	b := newHardeningBridge(t, cfg, filepath.Join(t.TempDir(), "state.json"), nil)

	// Default create without devin_mode must send devin_mode=free-for-teams.
	body, apiErr := b.Create(context.Background(), "fix the bug", "org-a", []byte(`{}`))
	if apiErr != nil {
		t.Fatalf("Create failed: %v", apiErr)
	}
	if got := ojson.GetBytes(body, "model").String(); got != freeModelID {
		t.Fatalf("model = %q, want %q", got, freeModelID)
	}
	if got := ojson.GetBytes(body, "model_label").String(); got != freeModelLabel {
		t.Fatalf("model_label = %q, want %q", got, freeModelLabel)
	}
	if got := ojson.GetBytes(body, "devin_mode").String(); got != freeDevinMode {
		t.Fatalf("devin_mode = %q, want %q", got, freeDevinMode)
	}
	f.mu.Lock()
	lastCall := f.webappCalls[len(f.webappCalls)-1]
	f.mu.Unlock()
	if got := ojson.Get(lastCall.Body, "additional_args.devin_mode").String(); got != freeDevinMode {
		t.Fatalf("sent additional_args.devin_mode = %q, want %q", got, freeDevinMode)
	}

	// Explicitly requesting a billed mode must be rejected with 400 (top-level and nested).
	for _, reqBody := range []string{
		`{"devin_mode":"normal"}`,
		`{"devin_mode":"swe-2-high"}`,
		`{"additional_args":{"devin_mode":"normal"}}`,
	} {
		if _, errBad := b.Create(context.Background(), "fix", "org-a", []byte(reqBody)); errBad == nil || errBad.Status != http.StatusBadRequest {
			t.Fatalf("Create(%s) = %v, want 400", reqBody, errBad)
		}
		if _, _, errBad := b.Enqueue("fix", "org-a", []byte(reqBody), false); errBad == nil || errBad.Status != http.StatusBadRequest {
			t.Fatalf("Enqueue(%s) = %v, want 400", reqBody, errBad)
		}
	}
}

func TestKillSwitchHaltsAndPersistsAcrossRestart(t *testing.T) {
	f := newFakeDevin(t)
	cfg := f.bridgeConfig()
	cfg.FreeOnly = true
	cfg.CDPURL = "none"
	statePath := filepath.Join(t.TempDir(), "state.json")
	now := time.Date(2026, 12, 8, 2, 0, 0, 0, time.UTC)
	b := newHardeningBridge(t, cfg, statePath, func() time.Time { return now })

	// Queue one ticket before halting.
	ticket, _, errEnq := b.Enqueue("queued work", "org-a", []byte(`{}`), false)
	if errEnq != nil {
		t.Fatalf("Enqueue: %v", errEnq)
	}
	if ticket.ID == 0 {
		t.Fatal("expected non-zero ticket id")
	}

	b.Halt("maintenance")
	if _, errCreate := b.Create(context.Background(), "new work", "org-a", []byte(`{}`)); errCreate == nil || errCreate.Status != http.StatusServiceUnavailable {
		t.Fatalf("Create while halted = %v, want 503", errCreate)
	}
	if _, _, errEnq2 := b.Enqueue("more work", "org-a", []byte(`{}`), false); errEnq2 == nil || errEnq2.Status != http.StatusServiceUnavailable {
		t.Fatalf("Enqueue while halted = %v, want 503", errEnq2)
	}
	if b.dispatchOnce(context.Background()) {
		t.Fatal("dispatchOnce must not progress while halted")
	}
	if f.createCalls.Load() != 0 {
		t.Fatalf("createCalls = %d, want 0", f.createCalls.Load())
	}
	h := b.Health(context.Background())
	if h["halted"] != true || h["ok"] != false {
		t.Fatalf("unexpected health while halted: %v", h)
	}
	b.Close()

	// Reload from disk: kill switch must persist.
	b2 := newHardeningBridge(t, cfg, statePath, func() time.Time { return now.Add(time.Minute) })
	if _, errCreate := b2.Create(context.Background(), "after restart", "org-a", []byte(`{}`)); errCreate == nil || errCreate.Status != http.StatusServiceUnavailable {
		t.Fatalf("Create after restart while halted = %v, want 503", errCreate)
	}
	b2.Resume()
	if !b2.dispatchOnce(context.Background()) {
		t.Fatal("dispatchOnce should dispatch queued ticket after Resume")
	}
	if f.createCalls.Load() != 1 {
		t.Fatalf("createCalls after Resume = %d, want 1", f.createCalls.Load())
	}
}

func TestStopOrgOnFirstRefusalAndResume(t *testing.T) {
	var mu sync.Mutex
	refuseOrgA := true
	createsByOrg := map[string]int{}

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		switch {
		case r.URL.Path == "/v1/sessions":
			writeFakeJSON(w, http.StatusOK, map[string]any{"sessions": []any{}})
		case strings.HasPrefix(r.URL.Path, "/v1/session/"):
			writeFakeJSON(w, http.StatusNotFound, map[string]string{"detail": "not found"})
		case r.URL.Path == "/api/sessions" && r.Method == http.MethodPost:
			orgID := r.Header.Get("x-cog-org-id")
			createsByOrg[orgID]++
			if orgID == "org-aaa" && refuseOrgA {
				writeFakeJSON(w, http.StatusForbidden, map[string]string{"detail": "free-for-teams concurrent limit reached"})
				return
			}
			var body map[string]any
			_ = json.NewDecoder(r.Body).Decode(&body)
			writeFakeJSON(w, http.StatusOK, map[string]any{"devin_id": body["devin_id"], "is_new_session": true})
		default:
			writeFakeJSON(w, http.StatusNotFound, map[string]string{"detail": "no route"})
		}
	}))
	t.Cleanup(srv.Close)

	cfg := config.DevinBridgeConfig{
		Enabled:       true,
		BaseURL:       srv.URL,
		WebappBaseURL: srv.URL,
		WebappToken:   "auth1_testtoken1234567890",
		CDPURL:        "none",
		FreeOnly:      true,
		Orgs: []config.DevinBridgeOrg{
			{Name: "org-a", OrgID: "org-aaa", APIKey: "key-a"},
			{Name: "org-b", OrgID: "org-bbb", APIKey: "key-b"},
		},
	}
	statePath := filepath.Join(t.TempDir(), "state.json")
	b := newHardeningBridge(t, cfg, statePath, nil)

	// First create on org-a gets a 403 refusal -> org-a is stopped.
	if _, errCreate := b.Create(context.Background(), "task 1", "org-a", []byte(`{}`)); errCreate == nil || errCreate.Status != http.StatusForbidden {
		t.Fatalf("Create org-a = %v, want 403", errCreate)
	}
	// Explicit create on org-a is now blocked locally with 503 without calling upstream.
	if _, errCreate := b.Create(context.Background(), "task 2", "org-a", []byte(`{}`)); errCreate == nil || errCreate.Status != http.StatusServiceUnavailable {
		t.Fatalf("second Create org-a = %v, want 503", errCreate)
	}
	mu.Lock()
	callsA := createsByOrg["org-aaa"]
	mu.Unlock()
	if callsA != 1 {
		t.Fatalf("org-a upstream create calls = %d, want 1", callsA)
	}

	// Auto-picked create skips stopped org-a and lands on org-b.
	body, errCreate := b.Create(context.Background(), "task 3", "", []byte(`{}`))
	if errCreate != nil {
		t.Fatalf("Create auto = %v", errCreate)
	}
	if gotOrg := ojson.GetBytes(body, "org").String(); gotOrg != "org-b" {
		t.Fatalf("auto org = %q, want org-b", gotOrg)
	}

	// OrgsStatus reports org-a stopped with 0 free slots.
	status := b.OrgsStatus(context.Background())
	if !status["org-a"].Stopped || status["org-a"].Free == nil || *status["org-a"].Free != 0 {
		t.Fatalf("unexpected org-a status: %+v", status["org-a"])
	}

	// Resume org-a and allow it to succeed.
	mu.Lock()
	refuseOrgA = false
	mu.Unlock()
	if errRes := b.ResumeOrg("org-a"); errRes != nil {
		t.Fatalf("ResumeOrg: %v", errRes)
	}
	if _, errCreate := b.Create(context.Background(), "task 4", "org-a", []byte(`{}`)); errCreate != nil {
		t.Fatalf("Create org-a after resume: %v", errCreate)
	}
}

func TestV3SessionTokenAndFreeSlotGating(t *testing.T) {
	var mu sync.Mutex
	freeActive := 0
	sessions := map[string]map[string]any{}
	terminated := []string{}
	messages := []map[string]string{}

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		auth := r.Header.Get("Authorization")
		switch {
		case r.URL.Path == "/toggleable-agent-versions":
			if auth != "Bearer devin-session-token$test-org-a" {
				writeFakeJSON(w, http.StatusUnauthorized, map[string]string{"detail": "bad token"})
				return
			}
			ids := []string{}
			for id := range sessions {
				ids = append(ids, "devin-"+id)
			}
			writeFakeJSON(w, http.StatusOK, map[string]any{
				"free_for_teams_eligible":       true,
				"free_for_teams_active":         freeActive,
				"free_for_teams_limit":          2,
				"free_for_teams_slot_devin_ids": ids,
			})
		case r.Method == http.MethodGet && r.URL.Path == "/v3/organizations/org-aaa/sessions":
			if r.URL.Query().Get("first") == "" || r.URL.Query().Get("limit") != "" {
				writeFakeJSON(w, http.StatusBadRequest, map[string]string{"detail": "v3 list requires first, not limit"})
				return
			}
			items := []any{}
			for _, s := range sessions {
				items = append(items, s)
			}
			writeFakeJSON(w, http.StatusOK, map[string]any{"items": items})
		case r.Method == http.MethodGet && strings.HasPrefix(r.URL.Path, "/v3/organizations/org-aaa/sessions/") && strings.HasSuffix(r.URL.Path, "/messages"):
			id := strings.TrimSuffix(strings.TrimPrefix(r.URL.Path, "/v3/organizations/org-aaa/sessions/"), "/messages")
			if strings.HasPrefix(id, "devin-") {
				writeFakeJSON(w, http.StatusNotFound, map[string]string{"detail": "v3 expects bare session id"})
				return
			}
			writeFakeJSON(w, http.StatusOK, map[string]any{"items": messages})
		case r.Method == http.MethodPost && strings.HasPrefix(r.URL.Path, "/v3/organizations/org-aaa/sessions/") && strings.HasSuffix(r.URL.Path, "/messages"):
			id := strings.TrimSuffix(strings.TrimPrefix(r.URL.Path, "/v3/organizations/org-aaa/sessions/"), "/messages")
			if strings.HasPrefix(id, "devin-") {
				writeFakeJSON(w, http.StatusNotFound, map[string]string{"detail": "v3 expects bare session id"})
				return
			}
			var body map[string]string
			_ = json.NewDecoder(r.Body).Decode(&body)
			messages = append(messages, map[string]string{"source": "user", "message": body["message"]})
			writeFakeJSON(w, http.StatusOK, map[string]any{"ok": true})
		case r.Method == http.MethodDelete && strings.HasPrefix(r.URL.Path, "/v3/organizations/org-aaa/sessions/"):
			id := strings.TrimPrefix(r.URL.Path, "/v3/organizations/org-aaa/sessions/")
			if strings.HasPrefix(id, "devin-") {
				writeFakeJSON(w, http.StatusNotFound, map[string]string{"detail": "v3 expects bare session id"})
				return
			}
			terminated = append(terminated, id)
			writeFakeJSON(w, http.StatusOK, map[string]any{"status": "terminated"})
		case r.Method == http.MethodGet && strings.HasPrefix(r.URL.Path, "/v3/organizations/org-aaa/sessions/"):
			id := strings.TrimPrefix(r.URL.Path, "/v3/organizations/org-aaa/sessions/")
			if strings.HasPrefix(id, "devin-") {
				writeFakeJSON(w, http.StatusNotFound, map[string]string{"detail": "v3 expects bare session id"})
				return
			}
			if s, ok := sessions[id]; ok {
				writeFakeJSON(w, http.StatusOK, s)
				return
			}
			writeFakeJSON(w, http.StatusNotFound, map[string]string{"detail": "not found"})
		case r.Method == http.MethodPost && r.URL.Path == "/api/sessions":
			var body map[string]any
			_ = json.NewDecoder(r.Body).Decode(&body)
			id, _ := body["devin_id"].(string)
			bareID := strings.TrimPrefix(id, "devin-")
			sessions[bareID] = map[string]any{"session_id": bareID, "status": "running"}
			freeActive++
			writeFakeJSON(w, http.StatusOK, map[string]any{"devin_id": id, "is_new_session": true})
		default:
			writeFakeJSON(w, http.StatusNotFound, map[string]string{"detail": "no route " + r.URL.Path})
		}
	}))
	t.Cleanup(srv.Close)

	cfg := config.DevinBridgeConfig{
		Enabled:       true,
		BaseURL:       srv.URL,
		WebappBaseURL: srv.URL,
		WebappToken:   "auth1_testtoken1234567890",
		CDPURL:        "none",
		FreeOnly:      true,
		Orgs: []config.DevinBridgeOrg{
			{Name: "org-a", OrgID: "org-aaa", APIKey: "devin-session-token$test-org-a"},
		},
	}
	b := newHardeningBridge(t, cfg, filepath.Join(t.TempDir(), "state.json"), nil)

	// Probe v1/v3 health must succeed via v3.
	h := b.Health(context.Background())
	v1Map, _ := h["v1"].(map[string]string)
	if v1Map["org-a"] != "ok" {
		t.Fatalf("probeV1 = %v, want org-a=ok", v1Map)
	}

	// Create two sessions (cap 2), third must return 429.
	c1, err1 := b.Create(context.Background(), "job 1", "org-a", []byte(`{}`))
	if err1 != nil {
		t.Fatalf("Create 1: %v", err1)
	}
	sid1 := ojson.GetBytes(c1, "session_id").String()
	if _, err2 := b.Create(context.Background(), "job 2", "org-a", []byte(`{}`)); err2 != nil {
		t.Fatalf("Create 2: %v", err2)
	}
	if _, err3 := b.Create(context.Background(), "job 3", "org-a", []byte(`{}`)); err3 == nil || err3.Status != http.StatusTooManyRequests {
		t.Fatalf("Create 3 = %v, want 429", err3)
	}

	// Detail, Message, Terminate must work via v3.
	if _, errDet := b.Detail(context.Background(), sid1); errDet != nil {
		t.Fatalf("Detail: %v", errDet)
	}
	if _, errMsg := b.Message(context.Background(), sid1, "follow up"); errMsg != nil {
		t.Fatalf("Message: %v", errMsg)
	}
	if _, errTerm := b.Terminate(context.Background(), sid1); errTerm != nil {
		t.Fatalf("Terminate: %v", errTerm)
	}
	mu.Lock()
	defer mu.Unlock()
	if len(messages) != 1 || messages[0]["message"] != "follow up" {
		t.Fatalf("messages = %+v, want 1 follow up", messages)
	}
	if len(terminated) != 1 || terminated[0] != v3SessionID(sid1) {
		t.Fatalf("terminated = %+v, want [%s]", terminated, v3SessionID(sid1))
	}
}

func TestFreeModeRefusal403StopsOrgWithoutTokenRefresh(t *testing.T) {
	var mu sync.Mutex
	createCalls := 0
	localDir := t.TempDir()
	// Put a different token in local storage so we can detect if refreshToken was erroneously called.
	writeTestWAL(t, filepath.Join(localDir, "000001.log"), 10, []testWALEntry{
		{valType: levelDBTypeValue, key: []byte("_https://app.devin.ai\x00\x01auth1_session"), val: []byte("\x01auth1_refreshed_should_not_be_used_999")},
	})

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		switch {
		case r.URL.Path == "/v1/sessions":
			writeFakeJSON(w, http.StatusOK, map[string]any{"sessions": []any{}})
		case r.URL.Path == "/api/sessions" && r.Method == http.MethodPost:
			createCalls++
			writeFakeJSON(w, http.StatusForbidden, map[string]string{
				"detail": "Free (powered by SWE-2.1) is only for sessions a person starts from the webapp, Slack, Teams, Desktop or the mobile apps.",
			})
		default:
			writeFakeJSON(w, http.StatusNotFound, map[string]string{"detail": "no route"})
		}
	}))
	t.Cleanup(srv.Close)

	cfg := config.DevinBridgeConfig{
		Enabled:         true,
		BaseURL:         srv.URL,
		WebappBaseURL:   srv.URL,
		WebappToken:     "auth1_initial_valid_token_1234567890",
		CDPURL:          "none",
		LocalStorageDir: localDir,
		FreeOnly:        true,
		Orgs: []config.DevinBridgeOrg{
			{Name: "org-a", OrgID: "org-aaa", APIKey: "key-a"},
		},
	}
	b := newHardeningBridge(t, cfg, filepath.Join(t.TempDir(), "state.json"), nil)

	if _, errCreate := b.Create(context.Background(), "task", "org-a", []byte(`{}`)); errCreate == nil || errCreate.Status != http.StatusForbidden {
		t.Fatalf("Create = %v, want 403", errCreate)
	}
	mu.Lock()
	calls := createCalls
	mu.Unlock()
	if calls != 1 {
		t.Fatalf("createCalls = %d, want 1 (must not refresh token and retry)", calls)
	}
	if tok, src := b.webappToken(); src != "config" || tok != cfg.WebappToken {
		t.Fatalf("webappToken = (%q, %q), want unchanged config token", tok, src)
	}
	status := b.OrgsStatus(context.Background())
	if !status["org-a"].Stopped {
		t.Fatalf("org-a should be stopped on 403 Free refusal, got %+v", status["org-a"])
	}
	// ResumeOrg must accept org_id as well as slug.
	if errRes := b.ResumeOrg("org-aaa"); errRes != nil {
		t.Fatalf("ResumeOrg(org-aaa): %v", errRes)
	}
	status2 := b.OrgsStatus(context.Background())
	if status2["org-a"].Stopped {
		t.Fatalf("org-a should be resumed via org_id, got %+v", status2["org-a"])
	}
}

func TestFreeSlotStatusCachingClampingAndFailClosed(t *testing.T) {
	var mu sync.Mutex
	toggleCalls := 0
	toggleStatus := http.StatusOK
	freeLimit := 1
	freeActive := 0

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		switch {
		case r.URL.Path == "/toggleable-agent-versions":
			toggleCalls++
			if toggleStatus != http.StatusOK {
				writeFakeJSON(w, toggleStatus, map[string]string{"detail": "upstream error"})
				return
			}
			writeFakeJSON(w, http.StatusOK, map[string]any{
				"free_for_teams_eligible":       true,
				"free_for_teams_active":         freeActive,
				"free_for_teams_limit":          freeLimit,
				"free_for_teams_slot_devin_ids": []string{},
			})
		case r.URL.Path == "/v1/sessions":
			writeFakeJSON(w, http.StatusOK, map[string]any{"sessions": []any{}})
		case r.URL.Path == "/api/sessions" && r.Method == http.MethodPost:
			var body map[string]any
			_ = json.NewDecoder(r.Body).Decode(&body)
			freeActive++
			writeFakeJSON(w, http.StatusOK, map[string]any{"devin_id": body["devin_id"], "is_new_session": true})
		default:
			writeFakeJSON(w, http.StatusNotFound, map[string]string{"detail": "no route"})
		}
	}))
	t.Cleanup(srv.Close)

	now := time.Date(2026, 12, 8, 12, 0, 0, 0, time.UTC)
	cfg := config.DevinBridgeConfig{
		Enabled:           true,
		BaseURL:           srv.URL,
		WebappBaseURL:     srv.URL,
		WebappToken:       "auth1_testtoken1234567890",
		CDPURL:            "none",
		FreeOnly:          true,
		MaxSessionsPerOrg: 2,
		Orgs: []config.DevinBridgeOrg{
			{Name: "org-a", OrgID: "org-aaa", APIKey: "key-a"},
		},
	}
	b, errNew := New(cfg, "", filepath.Join(t.TempDir(), "state.json"), Options{
		RetryAttempts:  1,
		RetryBackoff:   time.Millisecond,
		MinCreateGap:   -1,
		ListCacheTTL:   5 * time.Second,
		Now:            func() time.Time { return now },
		manualDispatch: true,
	})
	if errNew != nil {
		t.Fatalf("New: %v", errNew)
	}
	t.Cleanup(b.Close)

	// Two OrgsStatus calls within TTL should hit /toggleable-agent-versions only once
	// and clamp Cap to min(MaxSessionsPerOrg=2, free_for_teams_limit=1) = 1.
	s1 := b.OrgsStatus(context.Background())["org-a"]
	s2 := b.OrgsStatus(context.Background())["org-a"]
	if s1.Cap != 1 || s2.Cap != 1 || s1.Free == nil || *s1.Free != 1 {
		t.Fatalf("expected clamped cap=1, free=1; got %+v / %+v", s1, s2)
	}
	mu.Lock()
	calls := toggleCalls
	mu.Unlock()
	if calls != 1 {
		t.Fatalf("toggleCalls within TTL = %d, want 1", calls)
	}

	// Creating 1 session fills the clamped cap (1/1); second create must return 429.
	if _, errCreate := b.Create(context.Background(), "job 1", "org-a", []byte(`{}`)); errCreate != nil {
		t.Fatalf("Create 1: %v", errCreate)
	}
	if _, errCreate2 := b.Create(context.Background(), "job 2", "org-a", []byte(`{}`)); errCreate2 == nil || errCreate2.Status != http.StatusTooManyRequests {
		t.Fatalf("Create 2 beyond clamped limit = %v, want 429", errCreate2)
	}

	// Advance past TTL and fail /toggleable-agent-versions with 500: must fail closed (no silent fallback to /v1/sessions).
	now = now.Add(10 * time.Second)
	mu.Lock()
	toggleStatus = http.StatusInternalServerError
	mu.Unlock()
	s3 := b.OrgsStatus(context.Background())["org-a"]
	if s3.Error == "" {
		t.Fatalf("expected error on 500 from /toggleable-agent-versions under FreeOnly, got %+v", s3)
	}
	if _, errCreate3 := b.Create(context.Background(), "job 3", "org-a", []byte(`{}`)); errCreate3 == nil || errCreate3.Status != http.StatusBadGateway {
		t.Fatalf("Create on /toggleable-agent-versions 500 = %v, want 502", errCreate3)
	}
}

type testWALEntry struct {
	valType byte
	key     []byte
	val     []byte
}

func appendUvarint(dst []byte, v uint64) []byte {
	var buf [10]byte
	n := binary.PutUvarint(buf[:], v)
	return append(dst, buf[:n]...)
}

func writeTestWAL(t *testing.T, path string, baseSeq uint64, entries []testWALEntry) {
	t.Helper()
	var batch bytes.Buffer
	_ = binary.Write(&batch, binary.LittleEndian, baseSeq)
	_ = binary.Write(&batch, binary.LittleEndian, uint32(len(entries)))
	for _, e := range entries {
		batch.WriteByte(e.valType)
		batch.Write(appendUvarint(nil, uint64(len(e.key))))
		batch.Write(e.key)
		if e.valType == levelDBTypeValue {
			batch.Write(appendUvarint(nil, uint64(len(e.val))))
			batch.Write(e.val)
		}
	}
	payload := batch.Bytes()
	var wal bytes.Buffer
	wal.Write([]byte{0, 0, 0, 0}) // CRC placeholder
	_ = binary.Write(&wal, binary.LittleEndian, uint16(len(payload)))
	wal.WriteByte(1) // Full record
	wal.Write(payload)
	if err := os.WriteFile(path, wal.Bytes(), 0o600); err != nil {
		t.Fatalf("write WAL %s: %v", path, err)
	}
}

type testSSTEntry struct {
	userKey []byte
	seq     uint64
	valType byte
	val     []byte
}

func buildLevelDBDataBlock(entries []testSSTEntry) []byte {
	var blk bytes.Buffer
	for _, e := range entries {
		ikey := make([]byte, len(e.userKey)+8)
		copy(ikey, e.userKey)
		trailer := (e.seq << 8) | uint64(e.valType)
		binary.LittleEndian.PutUint64(ikey[len(e.userKey):], trailer)
		blk.Write(appendUvarint(nil, 0))
		blk.Write(appendUvarint(nil, uint64(len(ikey))))
		blk.Write(appendUvarint(nil, uint64(len(e.val))))
		blk.Write(ikey)
		blk.Write(e.val)
	}
	_ = binary.Write(&blk, binary.LittleEndian, uint32(0)) // restart 0
	_ = binary.Write(&blk, binary.LittleEndian, uint32(1)) // 1 restart
	return blk.Bytes()
}

// snappyEncodeLiteralOnly encodes src as a valid Snappy stream using literal chunks (for testing compType == 1).
func snappyEncodeLiteralOnly(src []byte) []byte {
	var out []byte
	out = appendUvarint(out, uint64(len(src)))
	for len(src) > 0 {
		chunk := src
		if len(chunk) > 60 {
			chunk = src[:60]
		}
		out = append(out, byte((len(chunk)-1)<<2))
		out = append(out, chunk...)
		src = src[len(chunk):]
	}
	return out
}

func writeTestSSTable(t *testing.T, path string, entries []testSSTEntry, compressed bool) {
	t.Helper()
	rawData := buildLevelDBDataBlock(entries)
	payload := rawData
	compType := byte(0)
	if compressed {
		payload = snappyEncodeLiteralOnly(rawData)
		compType = 1
	}
	var buf bytes.Buffer
	buf.Write(payload)
	buf.WriteByte(compType)
	buf.Write([]byte{0, 0, 0, 0}) // crc placeholder

	idxOff := uint64(buf.Len())
	last := entries[len(entries)-1]
	idxKey := make([]byte, len(last.userKey)+8)
	copy(idxKey, last.userKey)
	binary.LittleEndian.PutUint64(idxKey[len(last.userKey):], (last.seq<<8)|uint64(last.valType))
	var valBuf []byte
	valBuf = appendUvarint(valBuf, 0)
	valBuf = appendUvarint(valBuf, uint64(len(payload)))

	var idxBlock bytes.Buffer
	idxBlock.Write(appendUvarint(nil, 0))
	idxBlock.Write(appendUvarint(nil, uint64(len(idxKey))))
	idxBlock.Write(appendUvarint(nil, uint64(len(valBuf))))
	idxBlock.Write(idxKey)
	idxBlock.Write(valBuf)
	_ = binary.Write(&idxBlock, binary.LittleEndian, uint32(0))
	_ = binary.Write(&idxBlock, binary.LittleEndian, uint32(1))
	buf.Write(idxBlock.Bytes())
	buf.WriteByte(0)
	buf.Write([]byte{0, 0, 0, 0})

	var footer [levelDBFooterSize]byte
	fp := 0
	fp += binary.PutUvarint(footer[fp:], 0)
	fp += binary.PutUvarint(footer[fp:], 0)
	fp += binary.PutUvarint(footer[fp:], idxOff)
	fp += binary.PutUvarint(footer[fp:], uint64(idxBlock.Len()))
	copy(footer[levelDBFooterSize-8:], levelDBMagic)
	buf.Write(footer[:])
	if err := os.WriteFile(path, buf.Bytes(), 0o600); err != nil {
		t.Fatalf("write SSTable %s: %v", path, err)
	}
}

func TestLocalStorageTokenRefreshFromLogAndSSTable(t *testing.T) {
	devinKey := []byte("_https://app.devin.ai\x00\x01auth1_session")
	token1 := "auth1_first_token_value_1234567890"
	token2 := "auth1_second_token_value_abcdefghij"
	token3 := "auth1_snappy_token_value_klmnopqrst"

	// 1. WAL (.log) with exact app.devin.ai key.
	dir := t.TempDir()
	writeTestWAL(t, filepath.Join(dir, "000001.log"), 100, []testWALEntry{
		{valType: levelDBTypeValue, key: devinKey, val: []byte("\x01\"" + token1 + "\"")},
	})
	got, err := fetchTokenFromLocalStorage(dir, "app.devin.ai")
	if err != nil || got != token1 {
		t.Fatalf("fetchTokenFromLocalStorage(log) = (%q, %v), want %q", got, err, token1)
	}

	// 2. Multi-origin isolation: app.devin.ai has another key, evil.example has auth1_session.
	isoDir := t.TempDir()
	writeTestWAL(t, filepath.Join(isoDir, "000001.log"), 200, []testWALEntry{
		{valType: levelDBTypeValue, key: []byte("_https://app.devin.ai\x00\x01theme"), val: []byte("\x01dark")},
		{valType: levelDBTypeValue, key: []byte("_https://evil.example\x00\x01auth1_session"), val: []byte("\x01auth1_evil_token_12345678901234")},
	})
	if gotEvil, errEvil := fetchTokenFromLocalStorage(isoDir, "app.devin.ai"); errEvil == nil || gotEvil != "" {
		t.Fatalf("multi-origin leaked token: (%q, %v), want error", gotEvil, errEvil)
	}

	// 3. Uncompressed SSTable (.ldb) with exact internal key.
	sstDir := t.TempDir()
	writeTestSSTable(t, filepath.Join(sstDir, "000002.ldb"), []testSSTEntry{
		{userKey: devinKey, seq: 50, valType: levelDBTypeValue, val: []byte("\x01" + token2)},
	}, false)
	got2, err2 := fetchTokenFromLocalStorage(sstDir, "app.devin.ai")
	if err2 != nil || got2 != token2 {
		t.Fatalf("fetchTokenFromLocalStorage(ldb) = (%q, %v), want %q", got2, err2, token2)
	}

	// 4. Deletion tombstone (0x00) in newer WAL overrides older SSTable token.
	delDir := t.TempDir()
	writeTestSSTable(t, filepath.Join(delDir, "000002.ldb"), []testSSTEntry{
		{userKey: devinKey, seq: 50, valType: levelDBTypeValue, val: []byte("\x01" + token2)},
	}, false)
	writeTestWAL(t, filepath.Join(delDir, "000003.log"), 60, []testWALEntry{
		{valType: levelDBTypeDeletion, key: devinKey},
	})
	if gotDel, errDel := fetchTokenFromLocalStorage(delDir, "app.devin.ai"); errDel == nil || gotDel != "" {
		t.Fatalf("deletion tombstone ignored: (%q, %v), want error", gotDel, errDel)
	}

	// 5. Snappy-compressed (compType == 1) SSTable data block.
	snappyDir := t.TempDir()
	writeTestSSTable(t, filepath.Join(snappyDir, "000004.ldb"), []testSSTEntry{
		{userKey: devinKey, seq: 70, valType: levelDBTypeValue, val: []byte("\x01" + token3)},
	}, true)
	got3, err3 := fetchTokenFromLocalStorage(snappyDir, "app.devin.ai")
	if err3 != nil || got3 != token3 {
		t.Fatalf("fetchTokenFromLocalStorage(snappy ldb) = (%q, %v), want %q", got3, err3, token3)
	}

	// 5b. JSON object auth1_session ({"token":"auth1_...","userId":"..."}).
	jsonDir := t.TempDir()
	jsonPayload := `{"token":"` + token3 + `","userId":"user-1234567890"}`
	writeTestSSTable(t, filepath.Join(jsonDir, "000005.ldb"), []testSSTEntry{
		{userKey: devinKey, seq: 80, valType: levelDBTypeValue, val: []byte("\x01" + jsonPayload)},
	}, true)
	gotJSON, errJSON := fetchTokenFromLocalStorage(jsonDir, "app.devin.ai")
	if errJSON != nil || gotJSON != token3 {
		t.Fatalf("fetchTokenFromLocalStorage(json object) = (%q, %v), want %q", gotJSON, errJSON, token3)
	}

	// 6. Bridge.RefreshToken with cdp-url="none" uses LocalStorageDir.
	f := newFakeDevin(t)
	f.validToken = token2
	cfg := f.bridgeConfig()
	cfg.CDPURL = "none"
	cfg.WebappToken = ""
	cfg.LocalStorageDir = sstDir
	cfg.FreeOnly = true
	b := newHardeningBridge(t, cfg, filepath.Join(t.TempDir(), "state.json"), nil)
	refreshed, errRef := b.RefreshToken(context.Background())
	if errRef != nil || refreshed != token2 {
		t.Fatalf("RefreshToken = (%q, %v), want %q", refreshed, errRef, token2)
	}
	if _, errCreate := b.Create(context.Background(), "hello", "org-a", []byte(`{}`)); errCreate != nil {
		t.Fatalf("Create using localstorage token failed: %v", errCreate)
	}
}

func TestFreeOnlyPinsReasoningLowAndNotifiesDowngrade(t *testing.T) {
	f := newFakeDevin(t)
	cfg := f.bridgeConfig()
	cfg.FreeOnly = true
	b := newHardeningBridge(t, cfg, filepath.Join(t.TempDir(), "state.json"), nil)
	ctx := context.Background()

	// Health reports reasoning_effort pinned to low in FreeOnly mode.
	h := b.Health(ctx)
	if got, _ := h["reasoning_effort"].(string); got != "low" {
		t.Fatalf("Health reasoning_effort = %q, want low", got)
	}

	// Default / low reasoning create succeeds without downgrade notice.
	bodyLow, errLow := b.Create(ctx, "low task", "org-a", []byte(`{"reasoning_effort":"low"}`))
	if errLow != nil {
		t.Fatalf("Create(low): %v", errLow)
	}
	if got := ojson.GetBytes(bodyLow, "reasoning_effort").String(); got != "low" {
		t.Fatalf("low create reasoning_effort = %q, want low", got)
	}
	if ojson.GetBytes(bodyLow, "reasoning_downgraded").Bool() {
		t.Fatalf("low create should not be marked downgraded: %s", bodyLow)
	}

	// Higher reasoning create in FreeOnly mode pins to low and notifies caller.
	bodyHigh, errHigh := b.Create(ctx, "high task", "org-b", []byte(`{"reasoning_effort":"high"}`))
	if errHigh != nil {
		t.Fatalf("Create(high): %v", errHigh)
	}
	if got := ojson.GetBytes(bodyHigh, "reasoning_effort").String(); got != "low" {
		t.Fatalf("high create reasoning_effort = %q, want low", got)
	}
	if got := ojson.GetBytes(bodyHigh, "requested_reasoning_effort").String(); got != "high" {
		t.Fatalf("requested_reasoning_effort = %q, want high", got)
	}
	if !ojson.GetBytes(bodyHigh, "reasoning_downgraded").Bool() {
		t.Fatalf("expected reasoning_downgraded=true: %s", bodyHigh)
	}
	if notice := ojson.GetBytes(bodyHigh, "notice").String(); !strings.Contains(notice, "high") || !strings.Contains(notice, "low") {
		t.Fatalf("expected downgrade notice naming high and low, got %q", notice)
	}

	// Invalid reasoning_effort is rejected with 400.
	if _, errBad := b.Create(ctx, "bad effort", "org-a", []byte(`{"reasoning_effort":"turbo"}`)); errBad == nil || errBad.Status != http.StatusBadRequest {
		t.Fatalf("invalid reasoning_effort: got %v, want 400", errBad)
	}
}

func TestLocalStorageCorruptVarintDoesNotPanic(t *testing.T) {
	// M4 regression: 10-byte max varint (>= 2^63) in a LevelDB block or SSTable
	// index must return cleanly / return an error without panicking.
	maxVarint := []byte{0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x01} // 2^63

	// 1. Direct iterLevelDBBlock call with shared=2^63 and 1 restart entry.
	corruptBlk := append([]byte(nil), maxVarint...)
	corruptBlk = append(corruptBlk, 0x01, 0x01)             // unshared=1, valLen=1
	corruptBlk = append(corruptBlk, 0x00, 0x00, 0x00, 0x00) // restart[0]=0
	corruptBlk = append(corruptBlk, 0x01, 0x00, 0x00, 0x00) // nRestarts=1
	iterLevelDBBlock(corruptBlk, func(_, _ []byte) bool {
		t.Fatalf("corrupt block should not yield any entry")
		return true
	})

	// 1b. N1 regression: varints running past limit into restart array must not underflow/panic.
	// 2 bytes before restart array (limit=2), but 3-byte varint pushes p past limit.
	underflowBlk := []byte{0x80, 0x80, 0x01, 0x00, 0x00, 0x00, 0x01, 0x00, 0x00, 0x00}
	iterLevelDBBlock(underflowBlk, func(_, _ []byte) bool {
		t.Fatalf("underflow block should not yield any entry")
		return true
	})

	// 2. Corrupt SSTable (.ldb) on disk via fetchTokenFromLocalStorage.
	dir := t.TempDir()
	var sst []byte
	// Data block = corruptBlk + compType=0 + 4-byte dummy crc
	sst = append(sst, corruptBlk...)
	sst = append(sst, 0x00, 0, 0, 0, 0)
	// Index block with a single entry whose value handle has offset=2^63.
	var idxBlk []byte
	key := []byte("_https://app.devin.ai\x00\x01auth1_session" + "\x01\x00\x00\x00\x00\x00\x00\x00")
	val := append(append([]byte(nil), maxVarint...), maxVarint...)
	idxBlk = append(idxBlk, 0x00, byte(len(key)), byte(len(val)))
	idxBlk = append(idxBlk, key...)
	idxBlk = append(idxBlk, val...)
	idxBlk = append(idxBlk, 0x00, 0x00, 0x00, 0x00, 0x01, 0x00, 0x00, 0x00)
	idxOff := uint64(len(sst))
	sst = append(sst, idxBlk...)
	sst = append(sst, 0x00, 0, 0, 0, 0)
	footer := make([]byte, levelDBFooterSize)
	// metaindex handle (0,0) + index handle (idxOff, len(idxBlk))
	fp := 0
	footer[fp] = 0
	fp++
	footer[fp] = 0
	fp++
	fp += binary.PutUvarint(footer[fp:], idxOff)
	fp += binary.PutUvarint(footer[fp:], uint64(len(idxBlk)))
	copy(footer[levelDBFooterSize-8:], levelDBMagic)
	sst = append(sst, footer...)
	if errWrite := os.WriteFile(filepath.Join(dir, "000001.ldb"), sst, 0o600); errWrite != nil {
		t.Fatalf("write corrupt ldb: %v", errWrite)
	}
	if tok, errFetch := fetchTokenFromLocalStorage(dir, "app.devin.ai"); errFetch == nil || tok != "" {
		t.Fatalf("fetchTokenFromLocalStorage(corrupt) = (%q, %v), want error", tok, errFetch)
	}
}

func TestRefusalBodyMarkersPrecision(t *testing.T) {
	// m6: avoid false positives on ordinary auth/validation bodies.
	for _, benign := range []string{
		`{"detail":"not allowed"}`,
		`{"detail":"inaccurate field value"}`,
		`{"detail":"request size exceeded"}`,
		`{"detail":"please upgrade your browser"}`,
	} {
		if isOrgRefusalBody([]byte(benign)) {
			t.Fatalf("benign body falsely matched refusal: %s", benign)
		}
	}
	for _, refusal := range []string{
		`{"detail":"Free (powered by SWE-2.1) is only for sessions a person starts"}`,
		`{"detail":"free-for-teams concurrent limit reached"}`,
		`{"detail":"org quota exhausted"}`,
		`{"detail":"billing account suspended"}`,
	} {
		if !isOrgRefusalBody([]byte(refusal)) {
			t.Fatalf("refusal body missed: %s", refusal)
		}
	}
}

func TestClientSessionIDIdempotencyAndForeignSessionRejected(t *testing.T) {
	// R2-M1 & r2-m1 regression:
	// 1) A foreign existing session_id passed to POST /v1/devin/sessions must return 409,
	//    not register in FreeSessions, and chat continuation must return 404 with 0 messages.
	// 2) A repeated bridge-created session_id must return idempotently without a second
	//    webapp POST and without 429 even when the org is at capacity.
	var mu sync.Mutex
	foreignBare := "deadbeef000011112222333344445555"
	foreignID := "devin-" + foreignBare
	ownBare := "11112222333344445555666677778888"
	ownID := "devin-" + ownBare
	webappPosts := map[string]int{}
	postMsgCalls := 0
	activeCount := 0
	existing := map[string]bool{foreignBare: true}

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/toggleable-agent-versions":
			writeFakeJSON(w, http.StatusOK, map[string]any{
				"free_for_teams_eligible": true, "free_for_teams_active": activeCount, "free_for_teams_limit": 1, "free_for_teams_slot_devin_ids": []string{},
			})
		case r.Method == http.MethodPost && r.URL.Path == "/api/sessions":
			var body map[string]any
			_ = json.NewDecoder(r.Body).Decode(&body)
			id, _ := body["devin_id"].(string)
			bare := strings.TrimPrefix(id, "devin-")
			webappPosts[id]++
			if existing[bare] {
				writeFakeJSON(w, http.StatusConflict, map[string]string{"detail": "already exists"})
				return
			}
			existing[bare] = true
			activeCount = 1 // org is now full (1/1)
			writeFakeJSON(w, http.StatusOK, map[string]any{"devin_id": id, "is_new_session": true})
		case r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/messages"):
			postMsgCalls++
			writeFakeJSON(w, http.StatusOK, map[string]any{"ok": true})
		case r.Method == http.MethodGet && strings.HasPrefix(r.URL.Path, "/v3/organizations/org-aaa/sessions/"):
			bare := strings.TrimPrefix(r.URL.Path, "/v3/organizations/org-aaa/sessions/")
			if existing[bare] {
				writeFakeJSON(w, http.StatusOK, map[string]any{"session_id": bare, "status": "running", "status_detail": "waiting_for_user"})
				return
			}
			writeFakeJSON(w, http.StatusNotFound, map[string]string{"detail": "not found"})
		default:
			writeFakeJSON(w, http.StatusNotFound, map[string]string{"detail": "no route"})
		}
	}))
	t.Cleanup(srv.Close)

	cfg := &config.Config{
		DevinBridge: config.DevinBridgeConfig{
			Enabled:           true,
			BaseURL:           srv.URL,
			WebappBaseURL:     srv.URL,
			WebappToken:       "auth1_r2m1_test_token_1234567890",
			CDPURL:            "none",
			FreeOnly:          true,
			MaxSessionsPerOrg: 1,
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

	// 1. Foreign existing session_id -> 409, not registered in FreeSessions.
	recForeign := httptest.NewRecorder()
	engine.ServeHTTP(recForeign, httptest.NewRequest(http.MethodPost, "/v1/devin/sessions",
		strings.NewReader(`{"prompt":"adopt foreign","org":"org-a","session_id":"`+foreignID+`"}`)))
	if recForeign.Code != http.StatusConflict {
		t.Fatalf("foreign session_id create status = %d, want 409; body=%s", recForeign.Code, recForeign.Body.String())
	}
	if _, ok := h.bridge.store.freeSessionOrg(foreignID); ok {
		t.Fatalf("foreign session_id was registered in FreeSessions")
	}
	// Chat continuation of the foreign ID must return 404 with 0 upstream POST .../messages.
	recChat := httptest.NewRecorder()
	engine.ServeHTTP(recChat, httptest.NewRequest(http.MethodPost, "/v1/chat/completions",
		strings.NewReader(`{"model":"devin-free","session_id":"`+foreignID+`","messages":[{"role":"user","content":"hi"}]}`)))
	if recChat.Code != http.StatusNotFound {
		t.Fatalf("chat continuation of foreign session_id = %d, want 404; body=%s", recChat.Code, recChat.Body.String())
	}
	mu.Lock()
	gotMsgs := postMsgCalls
	mu.Unlock()
	if gotMsgs != 0 {
		t.Fatalf("POST .../messages called %d times, want 0", gotMsgs)
	}

	// 2. First create with bridge-supplied session_id succeeds and fills the 1/1 slot.
	recOwn1 := httptest.NewRecorder()
	engine.ServeHTTP(recOwn1, httptest.NewRequest(http.MethodPost, "/v1/devin/sessions",
		strings.NewReader(`{"prompt":"run task","org":"org-a","session_id":"`+ownID+`"}`)))
	if recOwn1.Code != http.StatusCreated {
		t.Fatalf("own create 1 status = %d, want 201; body=%s", recOwn1.Code, recOwn1.Body.String())
	}
	// Retry with the same session_id while org is full (1/1) must succeed idempotently
	// without a second webapp POST and without 429.
	recOwn2 := httptest.NewRecorder()
	engine.ServeHTTP(recOwn2, httptest.NewRequest(http.MethodPost, "/v1/devin/sessions",
		strings.NewReader(`{"prompt":"run task","org":"org-a","session_id":"`+ownID+`"}`)))
	if recOwn2.Code != http.StatusCreated {
		t.Fatalf("own create 2 (idempotent retry) status = %d, want 201; body=%s", recOwn2.Code, recOwn2.Body.String())
	}
	if got := ojson.GetBytes(recOwn2.Body.Bytes(), "session_id").String(); got != ownID {
		t.Fatalf("retry session_id = %q, want %q", got, ownID)
	}
	mu.Lock()
	ownPosts := webappPosts[ownID]
	mu.Unlock()
	if ownPosts != 1 {
		t.Fatalf("webapp POST count for %s = %d, want 1", ownID, ownPosts)
	}
}

func TestHealthReportsFreeSlotListFallbackDriftOn404(t *testing.T) {
	// m8 regression: when /toggleable-agent-versions returns 404, /v1/devin/health
	// must surface free_slot_source: "list-fallback" and free_slot_drift: true.
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.URL.Path == "/toggleable-agent-versions":
			writeFakeJSON(w, http.StatusNotFound, map[string]string{"detail": "not found"})
		case r.URL.Path == "/v1/sessions":
			writeFakeJSON(w, http.StatusOK, map[string]any{"sessions": []any{}})
		case strings.HasSuffix(r.URL.Path, "/limit-suspended-sessions"):
			writeFakeJSON(w, http.StatusOK, map[string]any{"ok": true})
		default:
			writeFakeJSON(w, http.StatusNotFound, map[string]string{"detail": "no route"})
		}
	}))
	t.Cleanup(srv.Close)

	cfg := config.DevinBridgeConfig{
		Enabled:           true,
		BaseURL:           srv.URL,
		WebappBaseURL:     srv.URL,
		WebappToken:       "auth1_m8_test_token_1234567890",
		CDPURL:            "none",
		FreeOnly:          true,
		MaxSessionsPerOrg: 2,
		Orgs: []config.DevinBridgeOrg{
			{Name: "org-a", OrgID: "org-aaa", APIKey: "key-a"},
		},
	}
	b := newHardeningBridge(t, cfg, filepath.Join(t.TempDir(), "state.json"), nil)
	h := b.Health(context.Background())
	if got, _ := h["free_slot_source"].(string); got != "list-fallback" {
		t.Fatalf("free_slot_source = %q, want list-fallback; health=%v", got, h)
	}
	if drift, _ := h["free_slot_drift"].(bool); !drift {
		t.Fatalf("free_slot_drift = %v, want true; health=%v", drift, h)
	}
}

func TestForeignSessionIDLookupErrorFailsClosedRetryable503(t *testing.T) {
	// r3-m1 regression: explicit foreign session_id with v3 GET returning 503 once
	// (then 200) and webapp returning 500 must fail closed with retryable 503,
	// zero webapp POSTs, and nothing registered in FreeSessions.
	var mu sync.Mutex
	foreignBare := "cafebabe000011112222333344445555"
	foreignID := "devin-" + foreignBare
	v3GetCalls := 0
	webappPosts := 0

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/toggleable-agent-versions":
			writeFakeJSON(w, http.StatusOK, map[string]any{
				"free_for_teams_eligible": true, "free_for_teams_active": 0, "free_for_teams_limit": 2, "free_for_teams_slot_devin_ids": []string{},
			})
		case r.Method == http.MethodPost && r.URL.Path == "/api/sessions":
			webappPosts++
			writeFakeJSON(w, http.StatusInternalServerError, map[string]string{"detail": "duplicate id"})
		case r.Method == http.MethodGet && r.URL.Path == "/v3/organizations/org-aaa/sessions/"+foreignBare:
			v3GetCalls++
			if v3GetCalls == 1 {
				writeFakeJSON(w, http.StatusServiceUnavailable, map[string]string{"detail": "temporary outage"})
				return
			}
			writeFakeJSON(w, http.StatusOK, map[string]any{"session_id": foreignBare, "status": "running", "status_detail": "waiting_for_user"})
		default:
			writeFakeJSON(w, http.StatusNotFound, map[string]string{"detail": "no route"})
		}
	}))
	t.Cleanup(srv.Close)

	cfg := &config.Config{
		DevinBridge: config.DevinBridgeConfig{
			Enabled:           true,
			BaseURL:           srv.URL,
			WebappBaseURL:     srv.URL,
			WebappToken:       "auth1_r3m1_test_token_1234567890",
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

	rec := httptest.NewRecorder()
	engine.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/v1/devin/sessions",
		strings.NewReader(`{"prompt":"adopt foreign","org":"org-a","session_id":"`+foreignID+`"}`)))
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("status = %d, want 503; body=%s", rec.Code, rec.Body.String())
	}
	if got := rec.Header().Get("x-should-retry"); got != "true" {
		t.Fatalf("x-should-retry = %q, want true", got)
	}
	mu.Lock()
	posts := webappPosts
	mu.Unlock()
	if posts != 0 {
		t.Fatalf("webapp POST count = %d, want 0", posts)
	}
	if _, ok := h.bridge.store.freeSessionOrg(foreignID); ok {
		t.Fatalf("foreign session_id must not be registered in FreeSessions")
	}
	if _, pending := h.bridge.store.pendingCreate(foreignID); pending {
		t.Fatalf("foreign session_id must not have a PendingCreate")
	}
}

func TestQueuedCreateWithAlreadyCreatedSessionIDIsIdempotent(t *testing.T) {
	// r3-n3 regression: queue:true with an already-created session_id completes
	// idempotently on dispatch without waiting for a slot or returning 409.
	var mu sync.Mutex
	ownID := "devin-22223333444455556666777788889999"
	webappPosts := 0
	activeCount := 0

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/toggleable-agent-versions":
			writeFakeJSON(w, http.StatusOK, map[string]any{
				"free_for_teams_eligible": true, "free_for_teams_active": activeCount, "free_for_teams_limit": 1, "free_for_teams_slot_devin_ids": []string{},
			})
		case r.Method == http.MethodPost && r.URL.Path == "/api/sessions":
			webappPosts++
			activeCount = 1
			writeFakeJSON(w, http.StatusOK, map[string]any{"devin_id": ownID, "is_new_session": true})
		default:
			writeFakeJSON(w, http.StatusNotFound, map[string]string{"detail": "no route"})
		}
	}))
	t.Cleanup(srv.Close)

	cfg := config.DevinBridgeConfig{
		Enabled:           true,
		BaseURL:           srv.URL,
		WebappBaseURL:     srv.URL,
		WebappToken:       "auth1_r3n3_test_token_1234567890",
		CDPURL:            "none",
		FreeOnly:          true,
		MaxSessionsPerOrg: 1,
		Orgs: []config.DevinBridgeOrg{
			{Name: "org-a", OrgID: "org-aaa", APIKey: "devin-session-token$test-a"},
		},
	}
	b := newHardeningBridge(t, cfg, filepath.Join(t.TempDir(), "state.json"), nil)
	reqBody := []byte(`{"prompt":"run task","org":"org-a","session_id":"` + ownID + `"}`)
	if _, errCreate := b.Create(context.Background(), "run task", "org-a", reqBody); errCreate != nil {
		t.Fatalf("initial Create: %v", errCreate)
	}
	// Org is now full (1/1); enqueueing the same session_id must complete idempotently on dispatch.
	ticket, ch, errEnq := b.Enqueue("run task", "org-a", reqBody, true)
	if errEnq != nil {
		t.Fatalf("Enqueue: %v", errEnq)
	}
	if !b.dispatchOnce(context.Background()) {
		t.Fatalf("dispatchOnce did not progress idempotent queued ticket")
	}
	res, done := b.Wait(context.Background(), ticket.ID, ch, time.Second)
	if !done || res.err != nil {
		t.Fatalf("Wait = (done=%v, err=%v), want done with nil err", done, res.err)
	}
	if got := ojson.GetBytes(res.body, "session_id").String(); got != ownID {
		t.Fatalf("queued idempotent session_id = %q, want %q", got, ownID)
	}
	mu.Lock()
	posts := webappPosts
	mu.Unlock()
	if posts != 1 {
		t.Fatalf("webapp POST count = %d, want 1", posts)
	}
}

func TestV3MissingSession403UnauthorizedAllowsExplicitCreate(t *testing.T) {
	// r4-m1 regression: live Devin v3 GET /v3/organizations/{org}/sessions/{id}
	// returns HTTP 403 with JSON detail "Unauthorized" for a never-created ID.
	// Explicit session_id create must treat that exact v3 shape as missing and
	// proceed, while 401 and other 403 bodies still fail closed with retryable 503.
	var mu sync.Mutex
	v3Status := http.StatusForbidden
	v3Body := map[string]any{
		"type":     "about:blank",
		"title":    "Forbidden",
		"status":   403,
		"detail":   "Unauthorized",
		"instance": "/v3/organizations/org-aaa/sessions/aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
	}
	webappPosts := 0

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/toggleable-agent-versions":
			writeFakeJSON(w, http.StatusOK, map[string]any{
				"free_for_teams_eligible": true, "free_for_teams_active": 0, "free_for_teams_limit": 2, "free_for_teams_slot_devin_ids": []string{},
			})
		case r.Method == http.MethodPost && r.URL.Path == "/api/sessions":
			webappPosts++
			var body map[string]any
			_ = json.NewDecoder(r.Body).Decode(&body)
			id, _ := body["devin_id"].(string)
			writeFakeJSON(w, http.StatusOK, map[string]any{"devin_id": id, "is_new_session": true})
		case r.Method == http.MethodGet && strings.HasPrefix(r.URL.Path, "/v3/organizations/org-aaa/sessions/"):
			writeFakeJSON(w, v3Status, v3Body)
		default:
			writeFakeJSON(w, http.StatusNotFound, map[string]string{"detail": "no route"})
		}
	}))
	t.Cleanup(srv.Close)

	cfg := &config.Config{
		DevinBridge: config.DevinBridgeConfig{
			Enabled:           true,
			BaseURL:           srv.URL,
			WebappBaseURL:     srv.URL,
			WebappToken:       "auth1_r4m1_test_token_1234567890",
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

	// 1. Live v3 403 Unauthorized shape -> treated as missing -> create succeeds.
	id1 := "devin-aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
	rec1 := httptest.NewRecorder()
	engine.ServeHTTP(rec1, httptest.NewRequest(http.MethodPost, "/v1/devin/sessions",
		strings.NewReader(`{"prompt":"run task","org":"org-a","session_id":"`+id1+`"}`)))
	if rec1.Code != http.StatusCreated {
		t.Fatalf("v3 403 Unauthorized create status = %d, want 201; body=%s", rec1.Code, rec1.Body.String())
	}
	if got := ojson.GetBytes(rec1.Body.Bytes(), "session_id").String(); got != id1 {
		t.Fatalf("session_id = %q, want %q", got, id1)
	}

	// 2. Non-Unauthorized 403 (e.g. WAF/policy block) -> fails closed with retryable 503 and 0 extra POSTs.
	mu.Lock()
	v3Status = http.StatusForbidden
	v3Body = map[string]any{"detail": "ip blocked"}
	mu.Unlock()
	id2 := "devin-bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
	rec2 := httptest.NewRecorder()
	engine.ServeHTTP(rec2, httptest.NewRequest(http.MethodPost, "/v1/devin/sessions",
		strings.NewReader(`{"prompt":"run task","org":"org-a","session_id":"`+id2+`"}`)))
	if rec2.Code != http.StatusServiceUnavailable || rec2.Header().Get("x-should-retry") != "true" {
		t.Fatalf("other 403 status=%d retry=%q, want 503 + true; body=%s", rec2.Code, rec2.Header().Get("x-should-retry"), rec2.Body.String())
	}

	// 3. 401 Unauthorized -> fails closed with retryable 503 and 0 extra POSTs.
	mu.Lock()
	v3Status = http.StatusUnauthorized
	v3Body = map[string]any{"detail": "Unauthorized"}
	mu.Unlock()
	id3 := "devin-cccccccccccccccccccccccccccccccc"
	rec3 := httptest.NewRecorder()
	engine.ServeHTTP(rec3, httptest.NewRequest(http.MethodPost, "/v1/devin/sessions",
		strings.NewReader(`{"prompt":"run task","org":"org-a","session_id":"`+id3+`"}`)))
	if rec3.Code != http.StatusServiceUnavailable || rec3.Header().Get("x-should-retry") != "true" {
		t.Fatalf("401 status=%d retry=%q, want 503 + true; body=%s", rec3.Code, rec3.Header().Get("x-should-retry"), rec3.Body.String())
	}

	mu.Lock()
	posts := webappPosts
	mu.Unlock()
	if posts != 1 {
		t.Fatalf("webapp POST count = %d, want 1", posts)
	}
}
