package devinbridge

import (
	"bytes"
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/MoeForge/moego/ojson"
	"github.com/gin-gonic/gin"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/config"
)

func testOptions() Options {
	return Options{
		RetryAttempts:    3,
		RetryBackoff:     time.Millisecond,
		MinCreateGap:     -1,
		ListCacheTTL:     -1,
		manualDispatch:   true,
		chromeVersionURL: "http://127.0.0.1:1/versions",
	}
}

func newTestBridge(t *testing.T, cfg config.DevinBridgeConfig, opts Options) *Bridge {
	t.Helper()
	b, errNew := New(cfg, "", filepath.Join(t.TempDir(), "devin-bridge.json"), opts)
	if errNew != nil {
		t.Fatalf("New() error = %v", errNew)
	}
	t.Cleanup(b.Close)
	return b
}

func newTestRouter(t *testing.T, cfg config.DevinBridgeConfig, opts Options) (*gin.Engine, *Handler) {
	t.Helper()
	gin.SetMode(gin.TestMode)
	h := NewHandler(&config.Config{DevinBridge: cfg}, filepath.Join(t.TempDir(), "devin-bridge.json"), opts)
	t.Cleanup(h.Close)
	r := gin.New()
	// Stands in for the proxy's auth middleware accepting a client key.
	r.Use(func(c *gin.Context) { c.Set("accessProvider", "test") })
	h.Register(r.Group("/v1/devin"))
	return r, h
}

func doRequest(r http.Handler, method, path, body string) *httptest.ResponseRecorder {
	var req *http.Request
	if body == "" {
		req = httptest.NewRequest(method, path, nil)
	} else {
		req = httptest.NewRequest(method, path, strings.NewReader(body))
		req.Header.Set("Content-Type", "application/json")
	}
	w := httptest.NewRecorder()
	r.ServeHTTP(w, req)
	return w
}

func field(w *httptest.ResponseRecorder, path string) ojson.Result {
	return ojson.GetBytes(w.Body.Bytes(), path)
}

func TestSessionHoldsSlot(t *testing.T) {
	cases := []struct {
		json string
		want bool
	}{
		{`{"status_enum":"working"}`, true},
		{`{"status_enum":"blocked"}`, true},
		{`{"status_enum":"Blocked"}`, true},
		{`{"status_enum":"resuming"}`, true},
		{`{"status":"running","status_enum":"finished"}`, true},
		{`{"status_enum":"finished"}`, false},
		{`{"status_enum":"expired"}`, false},
		{`{"status_enum":"terminated"}`, false},
		{`{"status_enum":"suspended"}`, false},
		{`{"status_enum":"sleeping"}`, false},
		{`{"status_enum":"stopped"}`, false},
		{`{}`, false},
	}
	for _, tc := range cases {
		if got := sessionHoldsSlot(ojson.Parse(tc.json)); got != tc.want {
			t.Errorf("sessionHoldsSlot(%s) = %v, want %v", tc.json, got, tc.want)
		}
	}
}

func TestValidSessionID(t *testing.T) {
	for id, want := range map[string]bool{
		"devin-0123abcd":                   true,
		"devin-" + strings.Repeat("a", 64): true,
		"devin-" + strings.Repeat("a", 65): false,
		"devin-0123":                       false,
		"devin-0123ABCD":                   false,
		"devin-../../x":                    false,
		"0123abcdef":                       false,
	} {
		if got := validSessionID(id); got != want {
			t.Errorf("validSessionID(%q) = %v, want %v", id, got, want)
		}
	}
}

func TestBlockedSessionsOccupySlots(t *testing.T) {
	f := newFakeDevin(t)
	f.addSession("org-a", "devin-aaaa0001", "working")
	f.addSession("org-a", "devin-aaaa0002", "blocked")
	f.addSession("org-a", "devin-aaaa0003", "finished")
	f.addSession("org-b", "devin-bbbb0001", "blocked")
	b := newTestBridge(t, f.bridgeConfig(), testOptions())

	status := b.OrgsStatus(context.Background())
	if a := status["org-a"]; a.Active == nil || *a.Active != 2 || *a.Free != 0 {
		t.Fatalf("org-a slots = %+v, want active 2 free 0", a)
	}
	if bb := status["org-b"]; bb.Active == nil || *bb.Active != 1 || *bb.Free != 1 {
		t.Fatalf("org-b slots = %+v, want active 1 free 1", bb)
	}

	_, errFull := b.Create(context.Background(), "hello", "org-a", []byte(`{}`))
	if errFull == nil || errFull.Status != http.StatusTooManyRequests {
		t.Fatalf("create in full org-a: err = %v, want 429", errFull)
	}
	body, errCreate := b.Create(context.Background(), "hello", "", []byte(`{}`))
	if errCreate != nil {
		t.Fatalf("create in any org: %v", errCreate)
	}
	if org := ojson.GetBytes(body, "org").String(); org != "org-b" {
		t.Fatalf("create picked %q, want org-b (the only org with a free slot)", org)
	}
	_, errAllFull := b.Create(context.Background(), "hello", "", []byte(`{}`))
	if errAllFull == nil || errAllFull.Status != http.StatusTooManyRequests {
		t.Fatalf("create with every org full: err = %v, want 429", errAllFull)
	}
}

func TestPickOrgPrefersMostFreeSlots(t *testing.T) {
	f := newFakeDevin(t)
	f.addSession("org-a", "devin-aaaa0001", "working")
	b := newTestBridge(t, f.bridgeConfig(), testOptions())
	org, ok := b.pickOrg(context.Background())
	if !ok || org.Name != "org-b" {
		t.Fatalf("pickOrg = %q, %v; want org-b", org.Name, ok)
	}
}

func TestPerOrgCapOverride(t *testing.T) {
	f := newFakeDevin(t)
	cfg := f.bridgeConfig()
	cfg.Orgs[0].MaxSessions = 3
	f.addSession("org-a", "devin-aaaa0001", "working")
	f.addSession("org-a", "devin-aaaa0002", "working")
	b := newTestBridge(t, cfg, testOptions())
	if _, errCreate := b.Create(context.Background(), "hi", "org-a", []byte(`{}`)); errCreate != nil {
		t.Fatalf("create under a cap of 3 with 2 active: %v", errCreate)
	}
}

func TestJustCreatedSessionsHoldSlotsBeforeTheyAreListed(t *testing.T) {
	f := newFakeDevin(t)
	f.hideNew = true
	cfg := f.bridgeConfig()
	cfg.Orgs = cfg.Orgs[:1]
	b := newTestBridge(t, cfg, testOptions())
	for i := 0; i < 2; i++ {
		if _, errCreate := b.Create(context.Background(), "hi", "org-a", []byte(`{}`)); errCreate != nil {
			t.Fatalf("create %d: %v", i, errCreate)
		}
	}
	_, errThird := b.Create(context.Background(), "hi", "org-a", []byte(`{}`))
	if errThird == nil || errThird.Status != http.StatusTooManyRequests {
		t.Fatalf("third create while the list lags: err = %v, want 429", errThird)
	}
}

func TestWebappCreateBodyAndHeaders(t *testing.T) {
	f := newFakeDevin(t)
	b := newTestBridge(t, f.bridgeConfig(), testOptions())
	request := []byte(`{"prompt":"build it","org":"org-b","devin_mode":"swe-2-high","title":"T","tags":["x"],"repos":["a/b"],"additional_args":{"bypass_approval":true,"devin_mode":"lite"},"queue":false}`)
	body, errCreate := b.Create(context.Background(), "build it", "org-b", request)
	if errCreate != nil {
		t.Fatalf("Create: %v", errCreate)
	}
	if len(f.webappCalls) != 1 {
		t.Fatalf("webapp calls = %d, want 1", len(f.webappCalls))
	}
	call := f.webappCalls[0]
	if call.OrgID != "org-bbb" {
		t.Errorf("x-cog-org-id = %q, want org-bbb", call.OrgID)
	}
	for header, want := range map[string]string{
		"x-cog-client":      "web",
		"x-cog-client-page": "/org/org-b",
		"Origin":            f.srv.URL,
		"Referer":           f.srv.URL + "/org/org-b",
	} {
		if got := call.Header.Get(header); got != want {
			t.Errorf("header %s = %q, want %q", header, got, want)
		}
	}
	if call.Header.Get("x-cog-page-load-id") == "" || !strings.Contains(call.Header.Get("User-Agent"), "Chrome/") {
		t.Errorf("missing page-load id or browser user agent: %v", call.Header)
	}
	sent := ojson.Parse(call.Body)
	checks := map[string]string{
		"user_message":                    "build it",
		"title":                           "T",
		"tags.0":                          "x",
		"repos.0":                         "a/b",
		"additional_args.devin_mode":      "swe-2-high",
		"additional_args.planning_mode":   "automatic",
		"additional_args.planner_type":    "fast",
		"additional_args.bypass_approval": "true",
	}
	for path, want := range checks {
		if got := sent.Get(path).String(); got != want {
			t.Errorf("body %s = %q, want %q (body %s)", path, got, want, call.Body)
		}
	}
	for _, absent := range []string{"prompt", "org", "queue"} {
		if sent.Get(absent).Exists() {
			t.Errorf("body has %q, which is not a webapp field: %s", absent, call.Body)
		}
	}
	id := sent.Get("devin_id").String()
	if !validSessionID(id) {
		t.Fatalf("devin_id %q is not a client-generated session id", id)
	}
	resp := ojson.ParseBytes(body)
	if resp.Get("session_id").String() != id || resp.Get("org").String() != "org-b" || resp.Get("origin").String() != "web" {
		t.Fatalf("create response = %s", body)
	}
	if org, ok := b.store.sessionOrg(id); !ok || org != "org-b" {
		t.Fatalf("session map has %q/%v for %s", org, ok, id)
	}
}

func TestWebappCreateRejectsBadOptions(t *testing.T) {
	f := newFakeDevin(t)
	b := newTestBridge(t, f.bridgeConfig(), testOptions())
	for _, req := range []string{`{"devin_mode":5}`, `{"devin_mode":""}`, `{"additional_args":"x"}`} {
		_, errCreate := b.Create(context.Background(), "hi", "", []byte(req))
		if errCreate == nil || errCreate.Status != http.StatusBadRequest {
			t.Errorf("create with %s: err = %v, want 400", req, errCreate)
		}
	}
	if n := f.createCalls.Load(); n != 0 {
		t.Fatalf("webapp creates = %d, want 0 for rejected options", n)
	}
}

func TestCreateRefreshesExpiredTokenFromChrome(t *testing.T) {
	f := newFakeDevin(t)
	f.validToken = "auth1_fresh"
	chrome := fakeChrome(t, `{"token":"auth1_fresh","expires":1}`)
	cfg := f.bridgeConfig()
	cfg.WebappToken = "auth1_stale"
	cfg.CDPURL = chrome.URL
	statePath := filepath.Join(t.TempDir(), "state.json")
	b, errNew := New(cfg, "", statePath, testOptions())
	if errNew != nil {
		t.Fatal(errNew)
	}
	defer b.Close()

	if _, errCreate := b.Create(context.Background(), "hi", "org-a", []byte(`{}`)); errCreate != nil {
		t.Fatalf("Create after refresh: %v", errCreate)
	}
	if len(f.webappCalls) != 2 || f.webappCalls[0].Token != "auth1_stale" || f.webappCalls[1].Token != "auth1_fresh" {
		t.Fatalf("webapp calls = %+v, want stale then fresh token", f.webappCalls)
	}
	if f.webappCalls[0].Session != f.webappCalls[1].Session {
		t.Fatalf("retry after refresh used a new devin_id; it must reuse the first one")
	}
	if tok, source := b.webappToken(); tok != "auth1_fresh" || source != "refreshed" {
		t.Fatalf("token = %q (%s), want refreshed auth1_fresh", tok, source)
	}
	data, _ := os.ReadFile(statePath)
	if !bytes.Contains(data, []byte("auth1_fresh")) {
		t.Fatalf("refreshed token not persisted: %s", data)
	}
	info, _ := os.Stat(statePath)
	if perm := info.Mode().Perm(); perm != 0o600 {
		t.Fatalf("state file mode = %o, want 600", perm)
	}

	b2, errReopen := New(cfg, "", statePath, testOptions())
	if errReopen != nil {
		t.Fatal(errReopen)
	}
	defer b2.Close()
	if tok, _ := b2.webappToken(); tok != "auth1_fresh" {
		t.Fatalf("token after restart = %q, want auth1_fresh", tok)
	}
	b2.UpdateConfig(config.DevinBridgeConfig{WebappToken: "auth1_newseed"}, "")
	if tok, source := b2.webappToken(); tok != "auth1_newseed" || source != "config" {
		t.Fatalf("after a new configured token: %q (%s), want the configured one", tok, source)
	}
}

func TestCreateWithExpiredTokenAndNoChrome(t *testing.T) {
	f := newFakeDevin(t)
	cfg := f.bridgeConfig()
	cfg.WebappToken = "auth1_stale"
	b := newTestBridge(t, cfg, testOptions())
	_, errCreate := b.Create(context.Background(), "hi", "org-a", []byte(`{}`))
	if errCreate == nil || errCreate.Status != http.StatusServiceUnavailable || !strings.Contains(errCreate.Detail, "refresh from Chrome failed") {
		t.Fatalf("err = %v, want 503 naming the failed refresh", errCreate)
	}
	if status, _, _ := b.webapp.get(); status != webappStatusExpired {
		t.Fatalf("webapp status = %s, want expired", status)
	}
}

func TestCreateWithoutTokenUsesChrome(t *testing.T) {
	f := newFakeDevin(t)
	chrome := fakeChrome(t, `"auth1_good"`)
	cfg := f.bridgeConfig()
	cfg.WebappToken = ""
	cfg.CDPURL = chrome.URL
	b := newTestBridge(t, cfg, testOptions())
	if _, errCreate := b.Create(context.Background(), "hi", "", []byte(`{}`)); errCreate != nil {
		t.Fatalf("Create: %v", errCreate)
	}
}

func TestRefreshTokenRejectsNonAuth1Values(t *testing.T) {
	f := newFakeDevin(t)
	chrome := fakeChrome(t, "null")
	cfg := f.bridgeConfig()
	cfg.CDPURL = chrome.URL
	b := newTestBridge(t, cfg, testOptions())
	if _, errRefresh := b.RefreshToken(context.Background()); errRefresh == nil {
		t.Fatal("RefreshToken with no auth1 value: want error")
	}
}

func TestCreateDriftIsReported(t *testing.T) {
	f := newFakeDevin(t)
	f.driftCreate = true
	b := newTestBridge(t, f.bridgeConfig(), testOptions())
	_, errCreate := b.Create(context.Background(), "hi", "org-a", []byte(`{}`))
	if errCreate == nil || errCreate.Status != http.StatusBadGateway {
		t.Fatalf("err = %v, want 502", errCreate)
	}
	if status, _, _ := b.webapp.get(); status != webappStatusDrift {
		t.Fatalf("webapp status = %s, want drift", status)
	}
}

func TestCreateRetries5xxWithSameSessionID(t *testing.T) {
	f := newFakeDevin(t)
	f.createFailures.Store(2)
	b := newTestBridge(t, f.bridgeConfig(), testOptions())
	if _, errCreate := b.Create(context.Background(), "hi", "org-a", []byte(`{}`)); errCreate != nil {
		t.Fatalf("Create: %v", errCreate)
	}
	if n := f.createCalls.Load(); n != 3 {
		t.Fatalf("webapp creates = %d, want 3", n)
	}
	first := f.webappCalls[0].Session
	for _, c := range f.webappCalls {
		if c.Session != first {
			t.Fatalf("retries changed devin_id: %v", f.webappCalls)
		}
	}
}

func TestRetryGivesUpAfterAttempts(t *testing.T) {
	f := newFakeDevin(t)
	f.listFailures.Store(100)
	b := newTestBridge(t, f.bridgeConfig(), testOptions())
	_, errCreate := b.Create(context.Background(), "hi", "org-a", []byte(`{}`))
	if errCreate == nil || errCreate.Status != http.StatusBadGateway {
		t.Fatalf("err = %v, want 502", errCreate)
	}
	if n := f.listCalls.Load(); n != 3 {
		t.Fatalf("list calls = %d, want 3 attempts", n)
	}
}

func TestRetryRecoversFrom5xx(t *testing.T) {
	f := newFakeDevin(t)
	f.listFailures.Store(2)
	b := newTestBridge(t, f.bridgeConfig(), testOptions())
	if _, errCreate := b.Create(context.Background(), "hi", "org-a", []byte(`{}`)); errCreate != nil {
		t.Fatalf("Create: %v", errCreate)
	}
}

func Test4xxIsNotRetried(t *testing.T) {
	f := newFakeDevin(t)
	f.addSession("org-a", "devin-aaaa0001", "working")
	b := newTestBridge(t, f.bridgeConfig(), testOptions())
	_, errMsg := b.Message(context.Background(), "devin-ffff0001", "hi")
	if errMsg == nil || errMsg.Status != http.StatusNotFound {
		t.Fatalf("err = %v, want 404", errMsg)
	}
	if n := f.messageCalls.Load(); n != 0 {
		t.Fatalf("message calls = %d, want 0 for an unknown session", n)
	}
}

// flakyTransport fails the first n requests with a network error.
type flakyTransport struct {
	failures atomic.Int32
	calls    atomic.Int32
	next     http.RoundTripper
}

func (f *flakyTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	f.calls.Add(1)
	if f.failures.Load() > 0 {
		f.failures.Add(-1)
		return nil, errors.New("connection reset by peer")
	}
	return f.next.RoundTrip(r)
}

func TestRetryOnNetworkErrorsWithBackoff(t *testing.T) {
	f := newFakeDevin(t)
	transport := &flakyTransport{next: http.DefaultTransport}
	transport.failures.Store(2)
	opts := testOptions()
	opts.HTTPClient = &http.Client{Transport: transport}
	opts.RetryBackoff = 20 * time.Millisecond
	b := newTestBridge(t, f.bridgeConfig(), opts)
	start := time.Now()
	if got := b.List(context.Background()); ojson.GetBytes(got, "errors").Exists() {
		t.Fatalf("List after transient network errors: %s", got)
	}
	// Backoff doubles: 20ms + 40ms before the third attempt succeeds.
	if elapsed := time.Since(start); elapsed < 60*time.Millisecond {
		t.Fatalf("elapsed %s, want at least 60ms of exponential backoff", elapsed)
	}
	if n := transport.calls.Load(); n != 4 { // 3 for org-a, 1 for org-b
		t.Fatalf("transport calls = %d, want 4", n)
	}

	transport.failures.Store(100)
	_, errDetail := b.Detail(context.Background(), "devin-aaaa0001")
	if errDetail == nil || errDetail.Status != http.StatusBadGateway {
		t.Fatalf("Detail with the network down: err = %v, want 502", errDetail)
	}
}

func TestSessionOperationsRouteToOwningOrg(t *testing.T) {
	f := newFakeDevin(t)
	f.addSession("org-b", "devin-bbbb0001", "working")
	b := newTestBridge(t, f.bridgeConfig(), testOptions())
	ctx := context.Background()

	if _, errMsg := b.Message(ctx, "devin-bbbb0001", "next step"); errMsg != nil {
		t.Fatalf("Message: %v", errMsg)
	}
	if len(f.messages) != 1 || f.messages[0] != "org-b:devin-bbbb0001:next step" {
		t.Fatalf("messages = %v", f.messages)
	}
	detail, errDetail := b.Detail(ctx, "devin-bbbb0001")
	if errDetail != nil {
		t.Fatalf("Detail: %v", errDetail)
	}
	d := ojson.ParseBytes(detail)
	if d.Get("org").String() != "org-b" || d.Get("messages.0.message").String() != "next step" {
		t.Fatalf("detail = %s", detail)
	}
	if org, _ := b.store.sessionOrg("devin-bbbb0001"); org != "org-b" {
		t.Fatalf("lookup was not remembered: %q", org)
	}
	if _, errTerm := b.Terminate(ctx, "devin-bbbb0001"); errTerm != nil {
		t.Fatalf("Terminate: %v", errTerm)
	}
	if len(f.terminated) != 1 || f.terminated[0] != "org-b:devin-bbbb0001" {
		t.Fatalf("terminated = %v", f.terminated)
	}

	if _, errBad := b.Detail(ctx, "devin-XYZ"); errBad == nil || errBad.Status != http.StatusBadRequest {
		t.Fatalf("invalid id: err = %v, want 400", errBad)
	}
	if _, errMissing := b.Terminate(ctx, "devin-cccc0001"); errMissing == nil || errMissing.Status != http.StatusNotFound {
		t.Fatalf("unknown session: err = %v, want 404", errMissing)
	}
	if _, errEmpty := b.Message(ctx, "devin-bbbb0001", "  "); errEmpty == nil || errEmpty.Status != http.StatusBadRequest {
		t.Fatalf("empty message: err = %v, want 400", errEmpty)
	}
}

func TestListTagsOrgsAndReportsFailures(t *testing.T) {
	f := newFakeDevin(t)
	f.addSession("org-a", "devin-aaaa0001", "working")
	f.addSession("org-b", "devin-bbbb0001", "finished")
	cfg := f.bridgeConfig()
	cfg.Orgs = append(cfg.Orgs, config.DevinBridgeOrg{Name: "org-c", OrgID: "org-ccc", APIKey: "bad-key"})
	b := newTestBridge(t, cfg, testOptions())
	got := ojson.ParseBytes(b.List(context.Background()))
	sessions := got.Get("sessions").Array()
	if len(sessions) != 2 || sessions[0].Get("org").String() != "org-a" || sessions[1].Get("org").String() != "org-b" {
		t.Fatalf("sessions = %s", got.Get("sessions").Raw)
	}
	if !strings.Contains(got.Get("errors.org-c").String(), "401") {
		t.Fatalf("errors = %s, want org-c 401", got.Get("errors").Raw)
	}
}

func TestQueueDispatchesWhenASlotFrees(t *testing.T) {
	f := newFakeDevin(t)
	cfg := f.bridgeConfig()
	cfg.Orgs = cfg.Orgs[:1]
	f.addSession("org-a", "devin-aaaa0001", "working")
	f.addSession("org-a", "devin-aaaa0002", "blocked")
	b := newTestBridge(t, cfg, testOptions())
	ctx := context.Background()

	ticket, ch, errEnqueue := b.Enqueue("queued work", "", []byte(`{"prompt":"queued work","devin_mode":"fast"}`), true)
	if errEnqueue != nil {
		t.Fatal(errEnqueue)
	}
	if b.dispatchOnce(ctx) {
		t.Fatal("dispatchOnce made progress with every slot taken")
	}
	if tickets := b.Tickets(); len(tickets) != 1 || tickets[0].Attempts != 0 || tickets[0].Status != ticketQueued {
		t.Fatalf("tickets = %+v, want one queued ticket with no attempt spent", tickets)
	}

	f.setStatus("org-a", "devin-aaaa0002", "finished")
	if !b.dispatchOnce(ctx) {
		t.Fatal("dispatchOnce did not dispatch after a slot freed")
	}
	if tickets := b.Tickets(); len(tickets) != 0 {
		t.Fatalf("tickets = %+v, want empty", tickets)
	}
	res, done := b.Wait(ctx, ticket.ID, ch, time.Second)
	if !done || res.err != nil || ojson.GetBytes(res.body, "org").String() != "org-a" {
		t.Fatalf("waiter got %s / %v / %v", res.body, res.err, done)
	}
	if mode := ojson.Get(f.webappCalls[0].Body, "additional_args.devin_mode").String(); mode != "fast" {
		t.Fatalf("queued create lost its options: devin_mode = %q", mode)
	}
}

func TestQueueOrderAndOrgPinning(t *testing.T) {
	f := newFakeDevin(t)
	f.addSession("org-a", "devin-aaaa0001", "working")
	f.addSession("org-a", "devin-aaaa0002", "working")
	b := newTestBridge(t, f.bridgeConfig(), testOptions())
	pinned, _, _ := b.Enqueue("pinned to full org", "org-a", nil, false)
	b.Enqueue("any org", "", nil, false)
	if !b.dispatchOnce(context.Background()) {
		t.Fatal("the ticket for any org must not wait behind one pinned to a full org")
	}
	got := b.Tickets()
	if len(got) != 1 || got[0].ID != pinned.ID || got[0].Attempts != 0 {
		t.Fatalf("tickets = %+v, want only the pinned ticket left, untouched", got)
	}
	if org := f.webappCalls[0].OrgID; org != "org-bbb" {
		t.Fatalf("the free ticket went to %s, want org-b", org)
	}
}

func TestQueuePersistsAcrossRestart(t *testing.T) {
	f := newFakeDevin(t)
	cfg := f.bridgeConfig()
	path := filepath.Join(t.TempDir(), "nested", "state.json")
	b, errNew := New(cfg, "", path, testOptions())
	if errNew != nil {
		t.Fatal(errNew)
	}
	t1, _, _ := b.Enqueue("one", "org-a", []byte(`{"prompt":"one","title":"keep me"}`), false)
	t2, _, _ := b.Enqueue("two", "", nil, false)
	b.store.rememberSession("devin-abcd0001", "org-b")
	b.Close()

	b2, errReopen := New(cfg, "", path, testOptions())
	if errReopen != nil {
		t.Fatal(errReopen)
	}
	defer b2.Close()
	tickets := b2.store.tickets()
	if len(tickets) != 2 || tickets[0].ID != t1.ID || tickets[1].ID != t2.ID || tickets[0].Org != "org-a" {
		t.Fatalf("tickets after restart = %+v", tickets)
	}
	if !strings.Contains(string(tickets[0].Request), "keep me") {
		t.Fatalf("ticket request lost: %s", tickets[0].Request)
	}
	t3, _, _ := b2.Enqueue("three", "", nil, false)
	if t3.ID != t2.ID+1 {
		t.Fatalf("ticket id after restart = %d, want %d", t3.ID, t2.ID+1)
	}
	if org, ok := b2.store.sessionOrg("devin-abcd0001"); !ok || org != "org-b" {
		t.Fatalf("session map after restart: %q %v", org, ok)
	}
	if !b2.dispatchOnce(context.Background()) {
		t.Fatal("restored ticket did not dispatch")
	}
	if title := ojson.Get(f.webappCalls[0].Body, "title").String(); title != "keep me" {
		t.Fatalf("restored ticket title = %q", title)
	}
}

func TestCorruptStateFileIsAnError(t *testing.T) {
	path := filepath.Join(t.TempDir(), "state.json")
	if errWrite := os.WriteFile(path, []byte("{not json"), 0o600); errWrite != nil {
		t.Fatal(errWrite)
	}
	if _, errNew := New(config.DevinBridgeConfig{}, "", path, testOptions()); errNew == nil {
		t.Fatal("New with a corrupt state file: want error")
	}
}

func TestTicketFailsAfterMaxAttempts(t *testing.T) {
	f := newFakeDevin(t)
	f.createFailures.Store(1000)
	cfg := f.bridgeConfig()
	cfg.MaxTicketAttempts = 2
	b := newTestBridge(t, cfg, testOptions())
	ticket, ch, _ := b.Enqueue("doomed", "", nil, true)
	ctx := context.Background()
	b.dispatchOnce(ctx)
	b.dispatchOnce(ctx)
	if got := b.Tickets()[0]; got.Attempts != 2 || got.Status != ticketQueued || got.LastError == "" {
		t.Fatalf("after two failed attempts: %+v", got)
	}
	b.dispatchOnce(ctx)
	got := b.Tickets()[0]
	if got.Status != ticketFailed || !strings.Contains(got.LastError, "max attempts") {
		t.Fatalf("ticket = %+v, want failed after max attempts", got)
	}
	res, done := b.Wait(ctx, ticket.ID, ch, time.Second)
	if !done || res.err == nil || res.err.Status != http.StatusServiceUnavailable {
		t.Fatalf("waiter got %v / %v, want 503", res.err, done)
	}
	if b.dispatchOnce(ctx) {
		t.Fatal("failed tickets must not be dispatched again")
	}
}

func TestTicketWithBadOptionsIsRefusedAtEnqueue(t *testing.T) {
	f := newFakeDevin(t)
	b := newTestBridge(t, f.bridgeConfig(), testOptions())
	if _, _, errEnqueue := b.Enqueue("x", "", []byte(`{"devin_mode":7}`), false); errEnqueue == nil || errEnqueue.Status != http.StatusBadRequest {
		t.Fatalf("Enqueue with a bad option: err = %v, want 400", errEnqueue)
	}
	if len(b.Tickets()) != 0 {
		t.Fatal("a refused request was queued")
	}
}

func TestCancelTicket(t *testing.T) {
	f := newFakeDevin(t)
	b := newTestBridge(t, f.bridgeConfig(), testOptions())
	ticket, _, _ := b.Enqueue("x", "", nil, false)
	if errCancel := b.CancelTicket(ticket.ID); errCancel != nil {
		t.Fatalf("first cancel: %v", errCancel)
	}
	if errAgain := b.CancelTicket(ticket.ID); errAgain == nil || errAgain.Status != http.StatusNotFound {
		t.Fatalf("second cancel: %v, want 404", errAgain)
	}
	if len(b.Tickets()) != 0 {
		t.Fatal("ticket still queued after cancel")
	}
}

func TestHealth(t *testing.T) {
	f := newFakeDevin(t)
	f.addSession("org-a", "devin-aaaa0001", "blocked")
	cfg := f.bridgeConfig()
	cfg.Orgs = append(cfg.Orgs, config.DevinBridgeOrg{Name: "org-c", OrgID: "org-ccc", APIKey: "bad-key"})
	b := newTestBridge(t, cfg, testOptions())
	b.Enqueue("x", "", nil, false)
	h := b.Health(context.Background())
	webapp := h["webapp"].(map[string]any)
	if webapp["status"] != webappStatusOK || webapp["token_source"] != "config" {
		t.Fatalf("webapp = %v", webapp)
	}
	v1 := h["v1"].(map[string]string)
	if v1["org-a"] != "ok" || v1["org-c"] != "invalid" {
		t.Fatalf("v1 = %v", v1)
	}
	free := h["orgs"].(map[string]any)
	if n := free["org-a"].(*int); *n != 1 {
		t.Fatalf("org-a free = %d, want 1 (a blocked session holds a slot)", *n)
	}
	if h["queued"] != 1 {
		t.Fatalf("queued = %v", h["queued"])
	}

	f.validToken = "auth1_other"
	b.webapp.invalidate()
	if status, _ := b.probeWebapp(context.Background()); status != webappStatusExpired {
		t.Fatalf("probe with a rejected token = %s, want expired", status)
	}
}

func TestRoutes(t *testing.T) {
	f := newFakeDevin(t)
	f.addSession("org-a", "devin-aaaa0001", "working")
	r, _ := newTestRouter(t, f.bridgeConfig(), testOptions())

	w := doRequest(r, http.MethodPost, "/v1/devin/sessions", `{"prompt":"go","org":"org-b"}`)
	if w.Code != http.StatusCreated || field(w, "org").String() != "org-b" {
		t.Fatalf("create: %d %s", w.Code, w.Body)
	}
	id := field(w, "session_id").String()

	w = doRequest(r, http.MethodGet, "/v1/devin/sessions/"+id, "")
	if w.Code != http.StatusOK || field(w, "messages.0.message").String() != "go" {
		t.Fatalf("status: %d %s", w.Code, w.Body)
	}
	w = doRequest(r, http.MethodPost, "/v1/devin/sessions/"+id+"/message", `{"message":"more"}`)
	if w.Code != http.StatusOK {
		t.Fatalf("message: %d %s", w.Code, w.Body)
	}
	w = doRequest(r, http.MethodGet, "/v1/devin/sessions", "")
	if w.Code != http.StatusOK || len(field(w, "sessions").Array()) != 2 {
		t.Fatalf("list: %d %s", w.Code, w.Body)
	}
	w = doRequest(r, http.MethodDelete, "/v1/devin/sessions/"+id, "")
	if w.Code != http.StatusOK {
		t.Fatalf("terminate: %d %s", w.Code, w.Body)
	}
	w = doRequest(r, http.MethodGet, "/v1/devin/orgs", "")
	if w.Code != http.StatusOK || field(w, "org-a.free").Int() != 1 {
		t.Fatalf("orgs: %d %s", w.Code, w.Body)
	}
	w = doRequest(r, http.MethodPost, "/v1/devin/sessions", `{"prompt":"later","queue":true}`)
	if w.Code != http.StatusAccepted || field(w, "ticket").Int() != 1 {
		t.Fatalf("enqueue: %d %s", w.Code, w.Body)
	}
	w = doRequest(r, http.MethodGet, "/v1/devin/queue", "")
	if w.Code != http.StatusOK || field(w, "queued.0.prompt").String() != "later" || field(w, "queued.0.request").Exists() {
		t.Fatalf("queue: %d %s", w.Code, w.Body)
	}
	w = doRequest(r, http.MethodDelete, "/v1/devin/queue/1", "")
	if w.Code != http.StatusOK {
		t.Fatalf("cancel: %d %s", w.Code, w.Body)
	}
	w = doRequest(r, http.MethodGet, "/v1/devin/health", "")
	if w.Code != http.StatusOK || field(w, "webapp.status").String() != webappStatusOK {
		t.Fatalf("health: %d %s", w.Code, w.Body)
	}
}

func TestRouteErrors(t *testing.T) {
	f := newFakeDevin(t)
	r, _ := newTestRouter(t, f.bridgeConfig(), testOptions())
	cases := []struct {
		method, path, body string
		want               int
		detail             string
	}{
		{http.MethodPost, "/v1/devin/sessions", `{"prompt":`, http.StatusBadRequest, "JSON object"},
		{http.MethodPost, "/v1/devin/sessions", `[1]`, http.StatusBadRequest, "JSON object"},
		{http.MethodPost, "/v1/devin/sessions", `{}`, http.StatusBadRequest, "prompt"},
		{http.MethodPost, "/v1/devin/sessions", `{"prompt":"  "}`, http.StatusBadRequest, "prompt"},
		{http.MethodPost, "/v1/devin/sessions", `{"prompt":5}`, http.StatusBadRequest, "prompt"},
		{http.MethodPost, "/v1/devin/sessions", `{"prompt":"x","org":"nope"}`, http.StatusBadRequest, "unknown org"},
		{http.MethodPost, "/v1/devin/sessions", `{"prompt":"x","org":"nope","queue":true}`, http.StatusBadRequest, "unknown org"},
		{http.MethodPost, "/v1/devin/sessions", `{"prompt":"` + strings.Repeat("a", maxPromptBytes+1) + `"}`, http.StatusBadRequest, "exceeds"},
		{http.MethodPost, "/v1/devin/sessions", `{"prompt":"` + strings.Repeat("a", maxRequestBodyBytes) + `"}`, http.StatusRequestEntityTooLarge, "too large"},
		{http.MethodPost, "/v1/devin/sessions/devin-aaaa0001/message", `{}`, http.StatusBadRequest, "message"},
		{http.MethodGet, "/v1/devin/sessions/not-a-session", "", http.StatusBadRequest, "invalid session id"},
		{http.MethodGet, "/v1/devin/sessions/devin-dddd0001", "", http.StatusNotFound, "not found"},
		{http.MethodDelete, "/v1/devin/sessions/devin-dddd0001", "", http.StatusNotFound, "not found"},
		{http.MethodDelete, "/v1/devin/queue/abc", "", http.StatusBadRequest, "invalid ticket"},
		{http.MethodDelete, "/v1/devin/queue/99", "", http.StatusNotFound, "ticket not found"},
		{http.MethodPost, "/v1/devin/refresh-token", "", http.StatusBadGateway, "cdp"},
	}
	for _, tc := range cases {
		w := doRequest(r, tc.method, tc.path, tc.body)
		if w.Code != tc.want || !strings.Contains(field(w, "detail").String(), tc.detail) {
			t.Errorf("%s %s: %d %s, want %d containing %q", tc.method, tc.path, w.Code, truncate(w.Body.String()), tc.want, tc.detail)
		}
	}
	w := doRequest(r, http.MethodPost, "/v1/devin/sessions", `{"prompt":"x","org":"nope"}`)
	if orgs := field(w, "orgs").Array(); len(orgs) != 2 {
		t.Fatalf("unknown org response should list the orgs: %s", w.Body)
	}
}

func truncate(s string) string {
	if len(s) > 200 {
		return s[:200] + "..."
	}
	return s
}

func TestCreateRouteReturns429WhenFull(t *testing.T) {
	f := newFakeDevin(t)
	for _, org := range []string{"org-a", "org-b"} {
		f.addSession(org, "devin-"+strings.Repeat(org[4:], 8)+"01", "working")
		f.addSession(org, "devin-"+strings.Repeat(org[4:], 8)+"02", "blocked")
	}
	r, _ := newTestRouter(t, f.bridgeConfig(), testOptions())
	w := doRequest(r, http.MethodPost, "/v1/devin/sessions", `{"prompt":"x"}`)
	if w.Code != http.StatusTooManyRequests {
		t.Fatalf("create with all orgs full: %d %s", w.Code, w.Body)
	}
}

func TestQueueWaitRoute(t *testing.T) {
	f := newFakeDevin(t)
	opts := testOptions()
	opts.manualDispatch = false
	r, _ := newTestRouter(t, f.bridgeConfig(), opts)
	w := doRequest(r, http.MethodPost, "/v1/devin/sessions", `{"prompt":"wait for me","queue":true,"wait":true,"wait_timeout":5}`)
	if w.Code != http.StatusCreated || !validSessionID(field(w, "session_id").String()) {
		t.Fatalf("queue+wait: %d %s", w.Code, w.Body)
	}
}

func TestQueueWaitTimesOut(t *testing.T) {
	f := newFakeDevin(t)
	cfg := f.bridgeConfig()
	cfg.Orgs = cfg.Orgs[:1]
	f.addSession("org-a", "devin-aaaa0001", "working")
	f.addSession("org-a", "devin-aaaa0002", "working")
	b := newTestBridge(t, cfg, testOptions())
	ticket, ch, _ := b.Enqueue("x", "", nil, true)
	if _, done := b.Wait(context.Background(), ticket.ID, ch, 10*time.Millisecond); done {
		t.Fatal("Wait returned done while the ticket is still queued")
	}
}

func TestDisabledAndReload(t *testing.T) {
	f := newFakeDevin(t)
	cfg := f.bridgeConfig()
	cfg.Enabled = false
	r, h := newTestRouter(t, cfg, testOptions())
	if w := doRequest(r, http.MethodGet, "/v1/devin/health", ""); w.Code != http.StatusNotFound {
		t.Fatalf("disabled health: %d", w.Code)
	}
	cfg.Enabled = true
	h.UpdateConfig(&config.Config{DevinBridge: cfg})
	if w := doRequest(r, http.MethodGet, "/v1/devin/orgs", ""); w.Code != http.StatusOK || !field(w, "org-b").Exists() {
		t.Fatalf("enabled by reload: %d %s", w.Code, w.Body)
	}
	cfg.Orgs = cfg.Orgs[:1]
	h.UpdateConfig(&config.Config{DevinBridge: cfg})
	if w := doRequest(r, http.MethodGet, "/v1/devin/orgs", ""); field(w, "org-b").Exists() {
		t.Fatalf("org-b still served after it was removed from the config: %s", w.Body)
	}
	cfg.Enabled = false
	h.UpdateConfig(&config.Config{DevinBridge: cfg})
	if w := doRequest(r, http.MethodGet, "/v1/devin/orgs", ""); w.Code != http.StatusNotFound {
		t.Fatalf("disabled by reload: %d", w.Code)
	}
}

func TestOrgsWithoutIDOrKeyAreIgnored(t *testing.T) {
	cfg := config.DevinBridgeConfig{Orgs: []config.DevinBridgeOrg{
		{Name: "a", OrgID: "org-1", APIKey: "k"},
		{Name: "b", APIKey: "k"},
		{Name: "c", OrgID: "org-3"},
		{Name: "a", OrgID: "org-4", APIKey: "k2"},
	}}
	if got := cfg.ActiveOrgs(); len(got) != 1 || got[0].OrgID != "org-1" {
		t.Fatalf("ActiveOrgs = %+v", got)
	}
}
