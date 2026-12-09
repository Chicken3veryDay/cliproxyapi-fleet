package devinbridge

import (
	"context"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/MoeForge/moego/ojson"
	"github.com/gin-gonic/gin"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/config"
)

func TestValidateCreateRequest(t *testing.T) {
	valid := []string{
		`{}`,
		`{"prompt":"x","org":"a","queue":true,"wait":false,"wait_timeout":60}`,
		`{"prompt":"x","org":null,"queue":null}`,
		`{"devin_mode":"swe-2-high","planning_mode":"interactive","planner_type":"fast"}`,
		`{"devin_mode":"swe-2.5-max"}`,
		`{"title":"Fix the build","tags":["a","b"],"repos":["o/r",{"name":"o/r2"}],"snapshot_id":"snap-1","detached":true,"unlisted":false}`,
		`{"additional_args":{"bypass_approval":true,"devin_mode":"lite","planning_mode":"disabled"}}`,
		`{"additional_args":null,"title":null}`,
		`{"session_secrets":[{"key":"K","value":"V"}],"devices":{"gpus":[{"type":"a100"}]},"rich_content":{"x":1}}`,
	}
	for _, body := range valid {
		if errValidate := validateCreateRequest([]byte(body)); errValidate != nil {
			t.Errorf("%s: unexpected error %v", body, errValidate)
		}
	}
	invalid := map[string]string{
		`[1]`:                           "JSON object",
		`{"promt":"typo"}`:              "unknown field(s): promt",
		`{"devin_id":"devin-0000aaaa"}`: "unknown field(s): devin_id",
		`{"user_message":"x","b":1}`:    "unknown field(s): b, user_message",
		`{"queue":"yes"}`:               "queue must be true or false",
		`{"wait":1}`:                    "wait must be true or false",
		`{"wait_timeout":0}`:            "wait_timeout",
		`{"wait_timeout":1.5}`:          "wait_timeout",
		`{"wait_timeout":99999}`:        "wait_timeout",
		`{"wait_timeout":"60"}`:         "wait_timeout",
		`{"devin_mode":""}`:             "devin_mode must be a non-empty string",
		`{"devin_mode":null}`:           "devin_mode must be a non-empty string",
		`{"devin_mode":"Normal"}`:       "not a valid mode name",
		`{"devin_mode":"../x"}`:         "not a valid mode name",
		`{"devin_mode":"` + strings.Repeat("a", 65) + `"}`: "not a valid mode name",
		`{"planning_mode":"sometimes"}`:                    "automatic, interactive or disabled",
		`{"title":5}`:                                      "title must be a string",
		`{"title":"   "}`:                                  "title must be 1 to",
		`{"title":"` + strings.Repeat("t", 301) + `"}`:     "title must be 1 to",
		`{"title":"a\u0007b"}`:                             "control characters",
		`{"snapshot_id":["x"]}`:                            "snapshot_id must be a string",
		`{"detached":"true"}`:                              "detached must be true or false",
		`{"tags":"a"}`:                                     "tags must be a list",
		`{"tags":[1]}`:                                     "each tag must be a string",
		`{"tags":["` + strings.Repeat("x", 65) + `"]}`:     "each tag must be 1 to",
		`{"repos":{"a":1}}`:                                "repos must be a list",
		`{"additional_args":[]}`:                           "additional_args must be an object",
		`{"additional_args":{"Bad Key":1}}`:                "not a valid name",
		`{"additional_args":{"devin_mode":3}}`:             "additional_args.devin_mode must be a non-empty string",
		`{"additional_args":{"planning_mode":"x"}}`:        "additional_args.planning_mode",
	}
	for body, want := range invalid {
		errValidate := validateCreateRequest([]byte(body))
		if errValidate == nil || errValidate.Status != http.StatusBadRequest || !strings.Contains(errValidate.Detail, want) {
			t.Errorf("%s: err = %v, want 400 containing %q", truncate(body), errValidate, want)
		}
	}
	var many []string
	for i := 0; i < maxTags+1; i++ {
		many = append(many, `"t"`)
	}
	if errValidate := validateCreateRequest([]byte(`{"tags":[` + strings.Join(many, ",") + `]}`)); errValidate == nil {
		t.Error("21 tags accepted")
	}
	var args []string
	for i := 0; i < maxAdditionalArgs+1; i++ {
		args = append(args, `"k`+strings.Repeat("x", i)+`":1`)
	}
	if errValidate := validateCreateRequest([]byte(`{"additional_args":{` + strings.Join(args, ",") + `}}`)); errValidate == nil {
		t.Error("33 additional_args accepted")
	}
}

func TestInvalidRequestsNeverReachDevin(t *testing.T) {
	f := newFakeDevin(t)
	r, _ := newTestRouter(t, f.bridgeConfig(), testOptions())
	for _, body := range []string{
		`{"prompt":"x","promt":"typo"}`,
		`{"prompt":"x","queue":true,"devin_mode":"Not Valid"}`,
		`{"prompt":"x","queue":"true"}`,
		`{"prompt":"x","wait_timeout":-5,"queue":true,"wait":true}`,
	} {
		w := doRequest(r, http.MethodPost, "/v1/devin/sessions", body)
		if w.Code != http.StatusBadRequest {
			t.Errorf("%s: %d %s, want 400", body, w.Code, w.Body)
		}
	}
	if n, l := f.createCalls.Load(), f.listCalls.Load(); n != 0 || l != 0 {
		t.Fatalf("invalid requests reached Devin: %d creates, %d list calls", n, l)
	}
	w := doRequest(r, http.MethodGet, "/v1/devin/queue", "")
	if len(field(w, "queued").Array()) != 0 {
		t.Fatalf("invalid request was queued: %s", w.Body)
	}
}

func TestBridgeRefusesUnauthenticatedRequests(t *testing.T) {
	f := newFakeDevin(t)
	gin.SetMode(gin.TestMode)
	h := NewHandler(&config.Config{DevinBridge: f.bridgeConfig()}, filepath.Join(t.TempDir(), "s.json"), testOptions())
	t.Cleanup(h.Close)
	r := gin.New()
	h.Register(r.Group("/v1/devin"))
	for _, req := range [][2]string{
		{http.MethodGet, "/v1/devin/health"},
		{http.MethodPost, "/v1/devin/sessions"},
		{http.MethodDelete, "/v1/devin/sessions/devin-aaaa0001"},
		{http.MethodPost, "/v1/devin/refresh-token"},
	} {
		w := doRequest(r, req[0], req[1], `{"prompt":"x"}`)
		if w.Code != http.StatusForbidden || !strings.Contains(field(w, "detail").String(), "access.api-keys") {
			t.Errorf("%s %s without proxy auth: %d %s, want 403", req[0], req[1], w.Code, w.Body)
		}
	}
	if f.createCalls.Load()+f.listCalls.Load() != 0 {
		t.Fatal("unauthenticated requests reached Devin")
	}
}

func TestQueueCap(t *testing.T) {
	f := newFakeDevin(t)
	cfg := f.bridgeConfig()
	cfg.MaxQueued = 2
	b := newTestBridge(t, cfg, testOptions())
	for i := 0; i < 2; i++ {
		if _, _, errEnqueue := b.Enqueue("x", "", nil, false); errEnqueue != nil {
			t.Fatal(errEnqueue)
		}
	}
	_, _, errFull := b.Enqueue("x", "", nil, false)
	if errFull == nil || errFull.Status != http.StatusTooManyRequests || !strings.Contains(errFull.Detail, "queue is full") {
		t.Fatalf("third enqueue: err = %v, want 429 queue is full", errFull)
	}
}

func TestStaleTicketsFailInsteadOfStartingLate(t *testing.T) {
	f := newFakeDevin(t)
	clock := newTestClock()
	opts := testOptions()
	opts.Now = clock.Now
	cfg := f.bridgeConfig()
	cfg.Orgs = cfg.Orgs[:1]
	cfg.MaxTicketAge = time.Hour
	f.addSession("org-a", "devin-aaaa0001", "working")
	f.addSession("org-a", "devin-aaaa0002", "blocked")
	b := newTestBridge(t, cfg, opts)
	b.Enqueue("old work", "", nil, false)
	clock.Advance(61 * time.Minute)
	f.setStatus("org-a", "devin-aaaa0002", "finished")
	b.dispatchOnce(context.Background())
	got := b.Tickets()
	if len(got) != 1 || got[0].Status != ticketFailed || !strings.Contains(got[0].LastError, "max-ticket-age") {
		t.Fatalf("tickets = %+v, want the stale ticket failed", got)
	}
	if f.createCalls.Load() != 0 {
		t.Fatal("a stale ticket started a session")
	}
}

func TestHourlyCreateCap(t *testing.T) {
	f := newFakeDevin(t)
	clock := newTestClock()
	opts := testOptions()
	opts.Now = clock.Now
	cfg := f.bridgeConfig()
	cfg.MaxCreatesPerHour = 2
	cfg.MaxSessionsPerOrg = 10
	b := newTestBridge(t, cfg, opts)
	ctx := context.Background()
	for i := 0; i < 2; i++ {
		if _, errCreate := b.Create(ctx, "x", "", nil); errCreate != nil {
			t.Fatal(errCreate)
		}
	}
	_, errCap := b.Create(ctx, "x", "", nil)
	if errCap == nil || errCap.Status != http.StatusTooManyRequests || errCap.RetryAfter <= 0 || !strings.Contains(errCap.Detail, "max-creates-per-hour") {
		t.Fatalf("third create: err = %+v, want 429 with Retry-After", errCap)
	}

	// The dispatcher waits for the budget without spending ticket attempts.
	b.Enqueue("queued", "", nil, false)
	if b.dispatchOnce(ctx) {
		t.Fatal("dispatched beyond the hourly cap")
	}
	if got := b.Tickets()[0]; got.Attempts != 0 {
		t.Fatalf("attempts = %d, want 0 while capped", got.Attempts)
	}
	if n := f.createCalls.Load(); n != 2 {
		t.Fatalf("creates sent = %d, want 2", n)
	}
	clock.Advance(time.Hour + time.Second)
	if !b.dispatchOnce(ctx) {
		t.Fatal("ticket not dispatched after the hour passed")
	}

	r, _ := newTestRouter(t, cfg, opts)
	for i := 0; i < 2; i++ {
		doRequest(r, http.MethodPost, "/v1/devin/sessions", `{"prompt":"x"}`)
	}
	w := doRequest(r, http.MethodPost, "/v1/devin/sessions", `{"prompt":"x"}`)
	if w.Code != http.StatusTooManyRequests || w.Header().Get("Retry-After") == "" {
		t.Fatalf("route over the cap: %d, Retry-After %q", w.Code, w.Header().Get("Retry-After"))
	}
}

func TestPreflightErrorsDoNotSpendHourlyCreateCap(t *testing.T) {
	f := newFakeDevin(t)
	f.addSession("org-a", "devin-aaaa0001", "working")
	clock := newTestClock()
	opts := testOptions()
	opts.Now = clock.Now
	cfg := f.bridgeConfig()
	cfg.MaxCreatesPerHour = 1
	cfg.MaxSessionsPerOrg = 10
	b := newTestBridge(t, cfg, opts)
	ctx := context.Background()

	// Pre-flight 409 conflicts must not consume the hourly create cap.
	for i := 0; i < 2; i++ {
		_, errConflict := b.Create(ctx, "x", "org-a", []byte(`{"session_id":"devin-aaaa0001"}`))
		if errConflict == nil || errConflict.Status != http.StatusConflict {
			t.Fatalf("attempt %d: err = %+v, want 409", i+1, errConflict)
		}
	}
	if _, errCreate := b.Create(ctx, "x", "org-a", nil); errCreate != nil {
		t.Fatalf("create after pre-flight 409s failed: %+v", errCreate)
	}
	if _, errCap := b.Create(ctx, "x", "org-a", nil); errCap == nil || errCap.Status != http.StatusTooManyRequests {
		t.Fatalf("second real create: err = %+v, want 429", errCap)
	}

	// Pre-flight 503 verification failures must not consume the hourly create cap.
	f503 := newFakeDevin(t)
	f503.detailFailures.Store(2)
	cfg503 := f503.bridgeConfig()
	cfg503.MaxCreatesPerHour = 1
	cfg503.MaxSessionsPerOrg = 10
	b503 := newTestBridge(t, cfg503, opts)
	for i := 0; i < 2; i++ {
		_, errPre := b503.Create(ctx, "x", "org-a", []byte(`{"session_id":"devin-bbbb0002"}`))
		if errPre == nil || errPre.Status != http.StatusServiceUnavailable {
			t.Fatalf("503 attempt %d: err = %+v, want 503 (not 429)", i+1, errPre)
		}
	}
	if _, errCreate := b503.Create(ctx, "x", "org-a", nil); errCreate != nil {
		t.Fatalf("create after pre-flight 503s failed: %+v", errCreate)
	}
}

func TestListCacheLimitsPolling(t *testing.T) {
	f := newFakeDevin(t)
	f.addSession("org-a", "devin-aaaa0001", "working")
	clock := newTestClock()
	opts := testOptions()
	opts.Now = clock.Now
	opts.ListCacheTTL = 3 * time.Second
	b := newTestBridge(t, f.bridgeConfig(), opts)
	ctx := context.Background()
	for i := 0; i < 5; i++ {
		b.OrgsStatus(ctx)
		b.List(ctx)
	}
	if n := f.listCalls.Load(); n != 2 {
		t.Fatalf("list calls = %d, want 2 (one per org) while polling within the cache window", n)
	}
	clock.Advance(4 * time.Second)
	b.OrgsStatus(ctx)
	if n := f.listCalls.Load(); n != 4 {
		t.Fatalf("list calls = %d, want 4 after the cache expired", n)
	}
	if _, errTerm := b.Terminate(ctx, "devin-aaaa0001"); errTerm != nil {
		t.Fatal(errTerm)
	}
	status := b.OrgsStatus(ctx)
	if a := status["org-a"]; *a.Active != 0 {
		t.Fatalf("org-a active = %d right after terminate, want 0 (cache invalidated)", *a.Active)
	}
}

func TestCredentialsOnlyOverHTTPS(t *testing.T) {
	if errCheck := checkSecureEndpoint("https://api.devin.ai/v1/sessions"); errCheck != nil {
		t.Fatal(errCheck)
	}
	for _, ok := range []string{"http://127.0.0.1:8/x", "http://localhost:9/x", "http://[::1]:9/x"} {
		if errCheck := checkSecureEndpoint(ok); errCheck != nil {
			t.Errorf("%s: %v", ok, errCheck)
		}
	}
	for _, bad := range []string{"http://api.devin.ai/v1", "http://10.0.0.5/x", "ftp://x/y", "notaurl"} {
		if checkSecureEndpoint(bad) == nil {
			t.Errorf("%s accepted for credentials", bad)
		}
	}

	f := newFakeDevin(t)
	cfg := f.bridgeConfig()
	cfg.BaseURL = "http://devin.example.invalid"
	cfg.WebappBaseURL = "http://devin.example.invalid"
	b := newTestBridge(t, cfg, testOptions())
	got := ojson.GetBytes(b.List(context.Background()), "errors.org-a").String()
	if !strings.Contains(got, "must use https") {
		t.Fatalf("plain-http base-url: %q, want a refusal", got)
	}
	if status, _ := b.probeWebapp(context.Background()); status != webappStatusError {
		t.Fatalf("webapp probe over plain http: %s, want error", status)
	}
}

func TestCDPMustBeLocal(t *testing.T) {
	for _, bad := range []string{"http://192.168.1.5:29229", "http://example.com:29229", "https://localhost:29229", "ws://localhost:29229"} {
		if _, errCheck := checkCDPURL(bad); errCheck == nil {
			t.Errorf("cdp-url %s accepted", bad)
		}
	}
	f := newFakeDevin(t)
	cfg := f.bridgeConfig()
	cfg.CDPURL = "http://192.168.1.5:29229"
	b := newTestBridge(t, cfg, testOptions())
	if _, errRefresh := b.RefreshToken(context.Background()); errRefresh == nil || !strings.Contains(errRefresh.Error(), "this machine") {
		t.Fatalf("RefreshToken with a remote cdp-url: %v", errRefresh)
	}
}

func TestCDPDebuggerURLIsPinnedToTheConfiguredHost(t *testing.T) {
	f := newFakeDevin(t)
	// The target list points the debugger at another host; the bridge must
	// still talk only to the configured DevTools endpoint.
	chrome := fakeChromeWithWSHost(t, "auth1_good", "198.51.100.7:9222")
	cfg := f.bridgeConfig()
	cfg.CDPURL = chrome.URL
	b := newTestBridge(t, cfg, testOptions())
	if tok, errRefresh := b.RefreshToken(context.Background()); errRefresh != nil || tok != "auth1_good" {
		t.Fatalf("RefreshToken = %q, %v; want the token from the configured host", tok, errRefresh)
	}
	if _, errPin := pinWebSocketURL("ws://x/json/other", mustURL(t, chrome.URL)); errPin == nil {
		t.Fatal("non-devtools debugger path accepted")
	}
}

func TestStateWriteDoesNotFollowSymlinks(t *testing.T) {
	dir := t.TempDir()
	target := filepath.Join(dir, "elsewhere.txt")
	if errWrite := os.WriteFile(target, []byte("keep"), 0o644); errWrite != nil {
		t.Fatal(errWrite)
	}
	path := filepath.Join(dir, "state.json")
	if errLink := os.Symlink(target, path); errLink != nil {
		t.Skip("symlinks unavailable:", errLink)
	}
	// Opening an existing symlinked state reads through it, which is fine; the
	// write must replace the link, not write into its target.
	_ = os.Remove(path)
	if errLink := os.Symlink(target, path); errLink != nil {
		t.Fatal(errLink)
	}
	s := &stateStore{path: path, state: persistedState{NextTicket: 1, Sessions: map[string]string{}}}
	s.setWebappToken("auth1_secret", time.Now())
	if data, _ := os.ReadFile(target); string(data) != "keep" {
		t.Fatalf("symlink target overwritten: %q", data)
	}
	info, errStat := os.Lstat(path)
	if errStat != nil || info.Mode()&os.ModeSymlink != 0 || info.Mode().Perm() != 0o600 {
		t.Fatalf("state file = %v %v, want a regular 0600 file", info.Mode(), errStat)
	}
	matches, _ := filepath.Glob(filepath.Join(dir, "*.tmp"))
	if len(matches) != 0 {
		t.Fatalf("temp files left behind: %v", matches)
	}
}

func TestSecretsStayOutOfResponses(t *testing.T) {
	f := newFakeDevin(t)
	chrome := fakeChrome(t, "auth1_good")
	cfg := f.bridgeConfig()
	cfg.CDPURL = chrome.URL
	r, _ := newTestRouter(t, cfg, testOptions())
	doRequest(r, http.MethodPost, "/v1/devin/refresh-token", "")
	for _, path := range []string{"/v1/devin/health", "/v1/devin/orgs", "/v1/devin/queue", "/v1/devin/sessions"} {
		w := doRequest(r, http.MethodGet, path, "")
		for _, secret := range []string{"auth1_good", "key-a", "key-b"} {
			if strings.Contains(w.Body.String(), secret) {
				t.Fatalf("%s leaks %q: %s", path, secret, w.Body)
			}
		}
	}
}

func mustURL(t *testing.T, raw string) *url.URL {
	t.Helper()
	u, errParse := url.Parse(raw)
	if errParse != nil {
		t.Fatal(errParse)
	}
	return u
}
