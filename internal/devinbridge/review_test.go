package devinbridge

import (
	"context"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/MoeForge/moego/ojson"
)

func (f *fakeDevin) sessionCount(org string) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.sessions[org])
}

func TestLostCreateResponseDoesNotDuplicateQueuedSession(t *testing.T) {
	f := newFakeDevin(t)
	f.conflictOnDuplicate = true
	f.lostCreates.Store(1)
	cfg := f.bridgeConfig()
	cfg.Orgs = cfg.Orgs[:1]
	opts := testOptions()
	opts.RetryAttempts = 1
	b := newTestBridge(t, cfg, opts)
	ticket, ch, _ := b.Enqueue("once", "", nil, true)

	// Devin stores the session but the answer is lost; the bridge asks the v1
	// API, finds the session and reports it created instead of failing.
	if !b.dispatchOnce(context.Background()) {
		t.Fatal("dispatch did not finish the ticket")
	}
	res, done := b.Wait(context.Background(), ticket.ID, ch, time.Second)
	if !done || res.err != nil || ojson.GetBytes(res.body, "session_id").String() != ticket.SessionID {
		t.Fatalf("waiter got %s / %v, want session %s", res.body, res.err, ticket.SessionID)
	}
	if n := f.sessionCount("org-a"); n != 1 {
		t.Fatalf("org-a has %d sessions, want exactly 1", n)
	}
}

func TestTicketRetriesReuseTheSameSessionID(t *testing.T) {
	f := newFakeDevin(t)
	f.createFailures.Store(1000)
	opts := testOptions()
	opts.RetryAttempts = 1
	b := newTestBridge(t, f.bridgeConfig(), opts)
	ticket, _, _ := b.Enqueue("x", "", nil, false)
	for i := 0; i < 3; i++ {
		b.dispatchOnce(context.Background())
	}
	if len(f.webappCalls) != 3 {
		t.Fatalf("creates = %d, want 3", len(f.webappCalls))
	}
	for _, call := range f.webappCalls {
		if call.Session != ticket.SessionID {
			t.Fatalf("attempt sent %s, want the ticket's %s every time", call.Session, ticket.SessionID)
		}
	}
}

func TestAmbiguousCreateFailureHoldsTheSlot(t *testing.T) {
	f := newFakeDevin(t)
	f.createFailures.Store(1)
	cfg := f.bridgeConfig()
	cfg.Orgs = cfg.Orgs[:1]
	cfg.MaxSessionsPerOrg = 1
	opts := testOptions()
	opts.RetryAttempts = 1
	b := newTestBridge(t, cfg, opts)
	if _, errCreate := b.Create(context.Background(), "x", "", nil); errCreate == nil {
		t.Fatal("want the 502 reported")
	}
	// Devin may have started the session; until the list shows otherwise the
	// slot stays taken, so a second create cannot overfill the org.
	_, errSecond := b.Create(context.Background(), "y", "", nil)
	if errSecond == nil || errSecond.Status != http.StatusTooManyRequests {
		t.Fatalf("second create after an unclear failure: %v, want 429", errSecond)
	}
}

func TestLostMessageResponseIsNotResent(t *testing.T) {
	f := newFakeDevin(t)
	f.addSession("org-a", "devin-aaaa0001", "working")
	f.lostMessages.Store(1)
	b := newTestBridge(t, f.bridgeConfig(), testOptions())
	if _, errMsg := b.Message(context.Background(), "devin-aaaa0001", "only once"); errMsg != nil {
		t.Fatalf("Message: %v", errMsg)
	}
	if len(f.messages) != 1 {
		t.Fatalf("messages delivered = %v, want exactly one", f.messages)
	}
}

func TestRefusedMessageIsRetried(t *testing.T) {
	f := newFakeDevin(t)
	f.addSession("org-a", "devin-aaaa0001", "working")
	f.failedMessages.Store(1)
	b := newTestBridge(t, f.bridgeConfig(), testOptions())
	if _, errMsg := b.Message(context.Background(), "devin-aaaa0001", "again"); errMsg != nil {
		t.Fatalf("Message: %v", errMsg)
	}
	if len(f.messages) != 1 || f.messageCalls.Load() != 2 {
		t.Fatalf("messages = %v after %d calls, want one delivered on the second call", f.messages, f.messageCalls.Load())
	}
}

func TestTokenOnlyFromTheDevinApp(t *testing.T) {
	f := newFakeDevin(t)
	evil := fakeChromeTabs(t, "auth1_attacker", "", []string{
		"https://evil.test/?devin.ai",
		"https://app.devin.ai.evil.test/",
		"http://app.devin.ai/",
		"https://devin.ai.evil.test/app.devin.ai",
	})
	cfg := f.bridgeConfig()
	cfg.CDPURL = evil.URL
	b := newTestBridge(t, cfg, testOptions())
	if tok, errRefresh := b.RefreshToken(context.Background()); errRefresh == nil {
		t.Fatalf("token %q taken from a tab that is not app.devin.ai", tok)
	}
	for raw, want := range map[string]bool{
		"https://app.devin.ai/org/x":     true,
		"https://APP.devin.ai/":          true,
		"https://evil.test/?devin.ai":    false,
		"https://app.devin.ai.evil.test": false,
		"http://app.devin.ai/":           false,
		"https://staging.example/":       false,
	} {
		if got := isDevinAppPage(raw, ""); got != want {
			t.Errorf("isDevinAppPage(%q) = %v, want %v", raw, got, want)
		}
	}
	if !isDevinAppPage("https://staging.example/x", "staging.example") {
		t.Error("the configured webapp host is not accepted")
	}
}

func TestPinnedDebuggerURLDropsExtras(t *testing.T) {
	cdp := mustURL(t, "http://127.0.0.1:29229")
	got, errPin := pinWebSocketURL("ws://user:pw@evil:1/devtools/page/1?x=1#f", cdp)
	if errPin != nil || got != "ws://127.0.0.1:29229/devtools/page/1" {
		t.Fatalf("pin = %q, %v", got, errPin)
	}
	if _, errPin := pinWebSocketURL("ws://x/devtools/../json", cdp); errPin == nil {
		t.Fatal("path with .. accepted")
	}
}

func TestRedirectsAreNotFollowed(t *testing.T) {
	var elsewhere atomic.Int32
	other := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		elsewhere.Add(1)
		w.WriteHeader(http.StatusOK)
	}))
	defer other.Close()
	redirector := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, other.URL+r.URL.Path, http.StatusTemporaryRedirect)
	}))
	defer redirector.Close()
	f := newFakeDevin(t)
	cfg := f.bridgeConfig()
	cfg.BaseURL = redirector.URL
	b := newTestBridge(t, cfg, testOptions())
	got := ojson.GetBytes(b.List(context.Background()), "errors.org-a").String()
	if elsewhere.Load() != 0 {
		t.Fatalf("the redirect was followed %d time(s)", elsewhere.Load())
	}
	if !strings.Contains(got, "307") {
		t.Fatalf("list error = %q, want the 307 reported", got)
	}
	if errStatus := upstreamError(upstreamResponse{Status: 307}).Status; errStatus != http.StatusBadGateway {
		t.Fatalf("a redirect maps to %d, want 502", errStatus)
	}
}

func TestUpstreamErrorsAreRedacted(t *testing.T) {
	resp := upstreamResponse{Status: 500, Body: []byte(`{"detail":"bad token auth1_s3cr3t.xyz for key apk_user_ABC123 and Bearer devin-session-token$eyJhbGciOi"}`)}
	got := resp.detail()
	for _, secret := range []string{"s3cr3t", "ABC123", "eyJhbGciOi"} {
		if strings.Contains(got, secret) {
			t.Fatalf("detail leaks %q: %s", secret, got)
		}
	}
	if !strings.Contains(got, "auth1_[redacted]") {
		t.Fatalf("detail = %s", got)
	}
	long := upstreamResponse{Status: 500, Body: []byte(strings.Repeat("x", 5000))}
	if len(long.detail()) > maxEchoBytes+40 {
		t.Fatalf("detail is %d bytes, want it capped", len(long.detail()))
	}
}

func TestDriftEchoIsCappedAndRedacted(t *testing.T) {
	f := newFakeDevin(t)
	f.driftCreate = true
	b := newTestBridge(t, f.bridgeConfig(), testOptions())
	_, errCreate := b.Create(context.Background(), "x", "org-a", nil)
	if errCreate == nil {
		t.Fatal("want drift error")
	}
	if raw, _ := errCreate.Extra["raw"].(string); len(raw) > maxEchoBytes {
		t.Fatalf("raw echo is %d bytes", len(raw))
	}
}

func TestQueueCapHoldsUnderConcurrency(t *testing.T) {
	f := newFakeDevin(t)
	cfg := f.bridgeConfig()
	cfg.MaxQueued = 5
	b := newTestBridge(t, cfg, testOptions())
	var wg sync.WaitGroup
	var accepted atomic.Int32
	for i := 0; i < 40; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if _, _, errEnqueue := b.Enqueue("x", "", nil, false); errEnqueue == nil {
				accepted.Add(1)
			}
		}()
	}
	wg.Wait()
	if accepted.Load() != 5 || len(b.Tickets()) != 5 {
		t.Fatalf("accepted %d, queued %d; want exactly 5", accepted.Load(), len(b.Tickets()))
	}
}

func TestInFlightTicketCannotBeCancelled(t *testing.T) {
	f := newFakeDevin(t)
	b := newTestBridge(t, f.bridgeConfig(), testOptions())
	ticket, _, _ := b.Enqueue("x", "", nil, false)
	if !b.beginAttempt(ticket.ID) {
		t.Fatal("beginAttempt")
	}
	if errCancel := b.CancelTicket(ticket.ID); errCancel == nil || errCancel.Status != http.StatusConflict {
		t.Fatalf("cancel while creating: %v, want 409", errCancel)
	}
	b.endAttempt()
	if errCancel := b.CancelTicket(ticket.ID); errCancel != nil {
		t.Fatalf("cancel after: %v", errCancel)
	}
	if b.beginAttempt(ticket.ID) {
		t.Fatal("a cancelled ticket started an attempt")
	}
}

func TestHourlyCapSurvivesRestart(t *testing.T) {
	f := newFakeDevin(t)
	cfg := f.bridgeConfig()
	cfg.MaxCreatesPerHour = 1
	path := filepath.Join(t.TempDir(), "state.json")
	b, _ := New(cfg, "", path, testOptions())
	if _, errCreate := b.Create(context.Background(), "x", "", nil); errCreate != nil {
		t.Fatal(errCreate)
	}
	b.Close()
	b2, _ := New(cfg, "", path, testOptions())
	defer b2.Close()
	if _, errCreate := b2.Create(context.Background(), "x", "", nil); errCreate == nil || errCreate.Status != http.StatusTooManyRequests {
		t.Fatalf("create after restart: %v, want 429 (cap remembered)", errCreate)
	}
}

func TestRemovedOrgIsRefusedNotCalledWithAnEmptyKey(t *testing.T) {
	f := newFakeDevin(t)
	b := newTestBridge(t, f.bridgeConfig(), testOptions())
	b.createMu.Lock()
	_, errSlot := b.reserveOrg(context.Background(), "gone")
	b.createMu.Unlock()
	if errSlot == nil || errSlot.Status != http.StatusBadRequest {
		t.Fatalf("reserveOrg(unknown) = %v, want 400", errSlot)
	}
	if f.listCalls.Load() != 0 {
		t.Fatal("Devin was called for an unknown org")
	}
}

func TestUnknownSessionLookupsAreCached(t *testing.T) {
	f := newFakeDevin(t)
	f.addSession("org-b", "devin-bbbb0001", "working")
	b := newTestBridge(t, f.bridgeConfig(), testOptions())
	for i := 0; i < 3; i++ {
		if _, errDetail := b.Detail(context.Background(), "devin-ffff0001"); errDetail == nil || errDetail.Status != http.StatusNotFound {
			t.Fatalf("Detail unknown: %v", errDetail)
		}
	}
	if n := f.detailCalls.Load(); n != 2 {
		t.Fatalf("lookups = %d, want 2 (one per org, then cached)", n)
	}
	f.detailCalls.Store(0)
	if _, errDetail := b.Detail(context.Background(), "devin-bbbb0001"); errDetail != nil {
		t.Fatal(errDetail)
	}
	if n := f.detailCalls.Load(); n != 2 {
		t.Fatalf("first Detail of a known session made %d calls, want 2 (org-a miss, org-b hit reused)", n)
	}
}

func TestManualRefreshCooldown(t *testing.T) {
	f := newFakeDevin(t)
	chrome := fakeChrome(t, "auth1_good")
	cfg := f.bridgeConfig()
	cfg.CDPURL = chrome.URL
	b := newTestBridge(t, cfg, testOptions())
	if errRefresh := b.ManualRefresh(context.Background()); errRefresh != nil {
		t.Fatal(errRefresh)
	}
	errAgain := b.ManualRefresh(context.Background())
	if errAgain == nil || errAgain.Status != http.StatusTooManyRequests || errAgain.RetryAfter <= 0 {
		t.Fatalf("second refresh: %v, want 429 with Retry-After", errAgain)
	}
}

func TestFailedTicketsDropTheirRequestAndAreCapped(t *testing.T) {
	f := newFakeDevin(t)
	cfg := f.bridgeConfig()
	cfg.MaxQueued = 2
	cfg.MaxTicketAttempts = 1
	f.createFailures.Store(1000)
	opts := testOptions()
	opts.RetryAttempts = 1
	b := newTestBridge(t, cfg, opts)
	for i := 0; i < 4; i++ {
		b.Enqueue(strings.Repeat("p", 500), "", []byte(`{"title":"secret plan"}`), false)
		b.dispatchOnce(context.Background())
		b.dispatchOnce(context.Background())
	}
	all := b.store.tickets()
	if len(all) != 2 {
		t.Fatalf("kept %d failed tickets, want 2 (max-queued)", len(all))
	}
	for _, tk := range all {
		if tk.Status != ticketFailed || tk.Request != nil || len(tk.Prompt) > failedPromptChars {
			t.Fatalf("failed ticket keeps data: status %s, request %q, prompt %d chars", tk.Status, tk.Request, len(tk.Prompt))
		}
	}
}

func TestNestedFieldValidation(t *testing.T) {
	for body, want := range map[string]string{
		`{"repos":[1]}`:                                                 "each repo",
		`{"board_ticket_ids":[{"a":1}]}`:                                "board_ticket_id",
		`{"session_secrets":{"k":"v"}}`:                                 "session_secrets",
		`{"session_secrets":[{"key":{"x":1}}]}`:                         "session secret fields",
		`{"devices":[1]}`:                                               "devices",
		`{"rich_content":1}`:                                            "rich_content",
		`{"parent_context":[[[[[[[[[["deep"]]]]]]]]]]}`:                 "levels deep",
		`{"rich_content":"` + strings.Repeat("r", 17000) + `"}`:         "rich_content",
		`{"additional_args":{"x":{"nested":1}}}`:                        "additional_args.x",
		`{"additional_args":{"x":[1]}}`:                                 "additional_args.x",
		`{"additional_args":{"x":"` + strings.Repeat("a", 1001) + `"}}`: "additional_args.x",
	} {
		errValidate := validateCreateRequest([]byte(body))
		if errValidate == nil || !strings.Contains(errValidate.Detail, want) {
			t.Errorf("%s: %v, want error naming %q", truncate(body), errValidate, want)
		}
	}
	for _, body := range []string{
		`{"repos":["o/r",{"name":"o/r2","branch":"main"}],"board_ticket_ids":["T-1"]}`,
		`{"session_secrets":[{"key":"API_TOKEN","value":"x","sensitive":true}]}`,
		`{"devices":{"gpus":[{"type":"a100"}]},"parent_context":{"a":{"b":"c"}},"rich_content":[{"type":"text","text":"hi"}]}`,
		`{"additional_args":{"slots":2,"disk_gb":50,"devin-rs":"true","bypass_approval":true,"board_id":null}}`,
	} {
		if errValidate := validateCreateRequest([]byte(body)); errValidate != nil {
			t.Errorf("%s: unexpected %v", body, errValidate)
		}
	}
}

func TestRepeatedMessageTextIsStillSent(t *testing.T) {
	f := newFakeDevin(t)
	f.addSession("org-a", "devin-aaaa0001", "working")
	b := newTestBridge(t, f.bridgeConfig(), testOptions())
	if _, errMsg := b.Message(context.Background(), "devin-aaaa0001", "ok"); errMsg != nil {
		t.Fatal(errMsg)
	}
	// The same text again, refused once: it did not arrive, so it is resent.
	f.failedMessages.Store(1)
	if _, errMsg := b.Message(context.Background(), "devin-aaaa0001", "ok"); errMsg != nil {
		t.Fatal(errMsg)
	}
	if len(f.messages) != 2 {
		t.Fatalf("delivered %v, want the repeated text delivered twice in total", f.messages)
	}
}

func TestMessageNotResentWhenDeliveryIsUnknown(t *testing.T) {
	f := newFakeDevin(t)
	f.addSession("org-a", "devin-aaaa0001", "working")
	f.lostMessages.Store(1)
	f.outageOnLostMessage = 100
	b := newTestBridge(t, f.bridgeConfig(), testOptions())
	_, errMsg := b.Message(context.Background(), "devin-aaaa0001", "careful")
	if errMsg == nil || errMsg.Status != http.StatusBadGateway || !strings.Contains(errMsg.Detail, "before sending it again") {
		t.Fatalf("err = %v, want 502 saying delivery is unknown", errMsg)
	}
	if len(f.messages) != 1 || f.messageCalls.Load() != 1 {
		t.Fatalf("message sent %d time(s), delivered %v; want one send only", f.messageCalls.Load(), f.messages)
	}
}

func TestRejectedRecentTokenIsNotReused(t *testing.T) {
	f := newFakeDevin(t)
	f.validToken = "auth1_new"
	chrome := fakeChrome(t, "auth1_new")
	cfg := f.bridgeConfig()
	cfg.CDPURL = chrome.URL
	b := newTestBridge(t, cfg, testOptions())
	b.store.setWebappToken("auth1_old", b.now()) // refreshed moments ago, now rejected
	if _, errCreate := b.Create(context.Background(), "x", "", nil); errCreate != nil {
		t.Fatalf("Create: %v (the just-rejected token must not be handed back)", errCreate)
	}
	if tok, _ := b.webappToken(); tok != "auth1_new" {
		t.Fatalf("token = %q, want auth1_new", tok)
	}
}

func TestChromeHoldingTheRejectedTokenIsReported(t *testing.T) {
	f := newFakeDevin(t)
	f.validToken = "auth1_new"
	chrome := fakeChrome(t, "auth1_old")
	cfg := f.bridgeConfig()
	cfg.CDPURL = chrome.URL
	cfg.WebappToken = "auth1_old"
	b := newTestBridge(t, cfg, testOptions())
	_, errCreate := b.Create(context.Background(), "x", "", nil)
	if errCreate == nil || !strings.Contains(errCreate.Detail, "same token") {
		t.Fatalf("err = %v, want a log-in-again message", errCreate)
	}
	if n := f.createCalls.Load(); n != 1 {
		t.Fatalf("creates = %d, want 1 (no second try with the same token)", n)
	}
}

func TestManualRefreshAlwaysReadsChrome(t *testing.T) {
	f := newFakeDevin(t)
	chrome := fakeChrome(t, "auth1_new")
	cfg := f.bridgeConfig()
	cfg.CDPURL = chrome.URL
	b := newTestBridge(t, cfg, testOptions())
	b.store.setWebappToken("auth1_old", b.now())
	if errRefresh := b.ManualRefresh(context.Background()); errRefresh != nil {
		t.Fatal(errRefresh)
	}
	if tok, _ := b.webappToken(); tok != "auth1_new" {
		t.Fatalf("token = %q, want auth1_new", tok)
	}
}

func TestTicketsWithoutSessionIDGetOneOnLoad(t *testing.T) {
	path := filepath.Join(t.TempDir(), "state.json")
	legacy := `{"next_ticket":3,"tickets":[{"ticket":2,"prompt":"x","enqueued_at":"2026-12-07T00:00:00Z","attempts":0,"status":"queued"}],"sessions":{}}`
	if errWrite := os.WriteFile(path, []byte(legacy), 0o600); errWrite != nil {
		t.Fatal(errWrite)
	}
	s, errOpen := openStateStore(path)
	if errOpen != nil {
		t.Fatal(errOpen)
	}
	if id := s.tickets()[0].SessionID; !validSessionID(id) {
		t.Fatalf("session id after load = %q", id)
	}
}
