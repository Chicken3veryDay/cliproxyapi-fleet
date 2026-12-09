package devinbridge

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/MoeForge/moego/ojson"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/config"
)

// testClock is a controllable clock for TTL tests.
type testClock struct {
	mu sync.Mutex
	t  time.Time
}

func newTestClock() *testClock { return &testClock{t: time.Date(2026, 12, 7, 12, 0, 0, 0, time.UTC)} }

func (c *testClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.t
}

func (c *testClock) Advance(d time.Duration) {
	c.mu.Lock()
	c.t = c.t.Add(d)
	c.mu.Unlock()
}

// fakeChromeVersions serves the Chrome version history API with a settable version.
func fakeChromeVersions(t *testing.T, version *atomic.Value, calls *atomic.Int32) *httptest.Server {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		writeFakeJSON(w, http.StatusOK, map[string]any{"versions": []map[string]string{{"version": version.Load().(string)}}})
	}))
	t.Cleanup(srv.Close)
	return srv
}

func TestUserAgentComesFromChrome(t *testing.T) {
	f := newFakeDevin(t)
	chrome := fakeChrome(t, `"auth1_good"`)
	cfg := f.bridgeConfig()
	cfg.CDPURL = chrome.URL
	b := newTestBridge(t, cfg, testOptions())

	b.maintain(context.Background())
	ua, source := b.userAgent()
	if source != uaSourceChrome || !strings.Contains(ua, " Chrome/159.0.7700.12 ") || strings.Contains(ua, "Headless") {
		t.Fatalf("User-Agent = %q (%s), want the Chrome one without Headless", ua, source)
	}
	if _, errCreate := b.Create(context.Background(), "hi", "", []byte(`{}`)); errCreate != nil {
		t.Fatal(errCreate)
	}
	if got := f.webappCalls[0].Header.Get("User-Agent"); got != ua {
		t.Fatalf("create sent User-Agent %q, want %q", got, ua)
	}
}

func TestUserAgentFollowsChromeStableWithoutChrome(t *testing.T) {
	f := newFakeDevin(t)
	var version atomic.Value
	version.Store("160.0.7801.3")
	var calls atomic.Int32
	versions := fakeChromeVersions(t, &version, &calls)
	clock := newTestClock()
	opts := testOptions()
	opts.chromeVersionURL = versions.URL
	opts.Now = clock.Now
	path := filepath.Join(t.TempDir(), "state.json")
	b, errNew := New(f.bridgeConfig(), "", path, opts)
	if errNew != nil {
		t.Fatal(errNew)
	}
	defer b.Close()

	if ua, source := b.userAgent(); source != uaSourceFallback || ua != fallbackUserAgent {
		t.Fatalf("before the first refresh: %q (%s)", ua, source)
	}
	b.maintain(context.Background())
	if ua, source := b.userAgent(); source != uaSourceChromeStable || !strings.Contains(ua, " Chrome/160.0.0.0 ") {
		t.Fatalf("User-Agent = %q (%s), want Chrome/160.0.0.0 from the stable channel", ua, source)
	}

	// A day later Chrome stable moves on and the User-Agent follows it.
	version.Store("161.0.1.2")
	clock.Advance(23 * time.Hour)
	b.maintain(context.Background())
	if calls.Load() != 1 {
		t.Fatalf("version API calls = %d, want 1 (User-Agent younger than a day)", calls.Load())
	}
	clock.Advance(2 * time.Hour)
	b.maintain(context.Background())
	if ua, _ := b.userAgent(); !strings.Contains(ua, " Chrome/161.0.0.0 ") {
		t.Fatalf("User-Agent after a day = %q, want Chrome/161.0.0.0", ua)
	}

	// The learned User-Agent survives a restart.
	b.Close()
	b2, errReopen := New(f.bridgeConfig(), "", path, opts)
	if errReopen != nil {
		t.Fatal(errReopen)
	}
	defer b2.Close()
	if ua, source := b2.userAgent(); source != uaSourceChromeStable || !strings.Contains(ua, "Chrome/161") {
		t.Fatalf("User-Agent after restart = %q (%s)", ua, source)
	}
}

func TestUserAgentRefreshFailureKeepsLastValue(t *testing.T) {
	f := newFakeDevin(t)
	var version atomic.Value
	version.Store("not-a-version")
	var calls atomic.Int32
	versions := fakeChromeVersions(t, &version, &calls)
	opts := testOptions()
	opts.chromeVersionURL = versions.URL
	b := newTestBridge(t, f.bridgeConfig(), opts)
	b.store.setUserAgent("Mozilla/5.0 Chrome/150.0.0.0", uaSourceChromeStable, time.Time{})
	b.maintain(context.Background())
	if ua, _ := b.userAgent(); ua != "Mozilla/5.0 Chrome/150.0.0.0" {
		t.Fatalf("User-Agent = %q, want the last good one kept", ua)
	}
}

func TestConfiguredUserAgentWins(t *testing.T) {
	f := newFakeDevin(t)
	var version atomic.Value
	version.Store("160.0.0.1")
	var calls atomic.Int32
	versions := fakeChromeVersions(t, &version, &calls)
	cfg := f.bridgeConfig()
	cfg.WebappUserAgent = "my-agent/1"
	opts := testOptions()
	opts.chromeVersionURL = versions.URL
	b := newTestBridge(t, cfg, opts)
	b.maintain(context.Background())
	if calls.Load() != 0 {
		t.Fatal("version API called although webapp-user-agent is set")
	}
	if ua, source := b.userAgent(); ua != "my-agent/1" || source != uaSourceConfig {
		t.Fatalf("User-Agent = %q (%s)", ua, source)
	}
}

func TestMaintainRenewsAnExpiredToken(t *testing.T) {
	f := newFakeDevin(t)
	f.validToken = "auth1_fresh"
	chrome := fakeChrome(t, "auth1_fresh")
	cfg := f.bridgeConfig()
	cfg.WebappToken = "auth1_stale"
	cfg.CDPURL = chrome.URL
	b := newTestBridge(t, cfg, testOptions())

	b.maintain(context.Background())
	if tok, source := b.webappToken(); tok != "auth1_fresh" || source != "refreshed" {
		t.Fatalf("token = %q (%s), want it renewed from Chrome", tok, source)
	}
	if status, _, _ := b.webapp.get(); status != webappStatusOK {
		t.Fatalf("webapp status = %s, want ok after renewal", status)
	}
	if n := f.createCalls.Load(); n != 0 {
		t.Fatalf("upkeep created %d session(s); it must only probe", n)
	}
}

func TestFailedTicketsExpire(t *testing.T) {
	f := newFakeDevin(t)
	clock := newTestClock()
	opts := testOptions()
	opts.Now = clock.Now
	cfg := f.bridgeConfig()
	cfg.WebappUserAgent = "x"
	cfg.MaxTicketAttempts = 1
	f.createFailures.Store(1000)
	b := newTestBridge(t, cfg, opts)
	failed, _, _ := b.Enqueue("bad", "", nil, false)
	b.dispatchOnce(context.Background())
	b.dispatchOnce(context.Background())
	if got := b.Tickets(); len(got) != 1 || got[0].Status != ticketFailed || !got[0].FailedAt.Equal(clock.Now()) {
		t.Fatalf("tickets = %+v, want one failed ticket stamped now", got)
	}
	clock.Advance(time.Hour)
	queued, _, _ := b.Enqueue("waiting", "org-a", nil, false)
	f.addSession("org-a", "devin-aaaa0001", "working")
	f.addSession("org-a", "devin-aaaa0002", "working")

	clock.Advance(22 * time.Hour)
	b.maintain(context.Background())
	if len(b.Tickets()) != 2 {
		t.Fatalf("tickets after 23h = %+v, want both kept", b.Tickets())
	}
	clock.Advance(2 * time.Hour)
	b.maintain(context.Background())
	got := b.Tickets()
	if len(got) != 1 || got[0].ID != queued.ID {
		t.Fatalf("tickets after 25h = %+v, want only queued ticket %d (failed %d dropped)", got, queued.ID, failed.ID)
	}
}

func TestFailedTicketTTLNegativeKeepsThem(t *testing.T) {
	f := newFakeDevin(t)
	clock := newTestClock()
	opts := testOptions()
	opts.Now = clock.Now
	cfg := f.bridgeConfig()
	cfg.FailedTicketTTL = -1
	cfg.WebappUserAgent = "x"
	cfg.MaxTicketAttempts = 1
	f.createFailures.Store(1000)
	b := newTestBridge(t, cfg, opts)
	b.Enqueue("bad", "", nil, false)
	b.dispatchOnce(context.Background())
	b.dispatchOnce(context.Background())
	clock.Advance(365 * 24 * time.Hour)
	b.maintain(context.Background())
	if len(b.Tickets()) != 1 {
		t.Fatal("failed ticket dropped although failed-ticket-ttl is negative")
	}
}

// fakeForwardProxy is a plain HTTP forward proxy that counts requests by host.
type fakeForwardProxy struct {
	srv   *httptest.Server
	mu    sync.Mutex
	hosts []string
}

func newFakeForwardProxy(t *testing.T) *fakeForwardProxy {
	t.Helper()
	p := &fakeForwardProxy{}
	p.srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		p.mu.Lock()
		p.hosts = append(p.hosts, r.URL.Host)
		p.mu.Unlock()
		out, _ := http.NewRequestWithContext(r.Context(), r.Method, r.URL.String(), r.Body)
		out.Header = r.Header.Clone()
		resp, errDo := http.DefaultTransport.RoundTrip(out)
		if errDo != nil {
			http.Error(w, errDo.Error(), http.StatusBadGateway)
			return
		}
		defer func() { _ = resp.Body.Close() }()
		for k, v := range resp.Header {
			w.Header()[k] = v
		}
		w.WriteHeader(resp.StatusCode)
		_, _ = io.Copy(w, resp.Body)
	}))
	t.Cleanup(p.srv.Close)
	return p
}

func (p *fakeForwardProxy) count() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return len(p.hosts)
}

func TestDevinCallsUseTheProxyAndChromeStaysDirect(t *testing.T) {
	f := newFakeDevin(t)
	chrome := fakeChrome(t, "auth1_good")
	proxy := newFakeForwardProxy(t)
	cfg := f.bridgeConfig()
	cfg.CDPURL = chrome.URL
	opts := testOptions()
	b, errNew := New(cfg, proxy.srv.URL, filepath.Join(t.TempDir(), "s.json"), opts)
	if errNew != nil {
		t.Fatal(errNew)
	}
	defer b.Close()

	if got := b.List(context.Background()); ojson.GetBytes(got, "errors").Exists() {
		t.Fatalf("List through the proxy: %s", got)
	}
	if _, errCreate := b.Create(context.Background(), "hi", "", []byte(`{}`)); errCreate != nil {
		t.Fatalf("Create through the proxy: %v", errCreate)
	}
	viaProxy := proxy.count()
	if viaProxy == 0 {
		t.Fatal("no Devin call went through requests.proxy-url")
	}
	if _, errRefresh := b.RefreshToken(context.Background()); errRefresh != nil {
		t.Fatalf("RefreshToken: %v", errRefresh)
	}
	if proxy.count() != viaProxy {
		t.Fatalf("Chrome DevTools calls went through the proxy (%d -> %d)", viaProxy, proxy.count())
	}

	// The bridge's own proxy-url overrides the global one; "direct" bypasses it.
	cfg.ProxyURL = "direct"
	b.UpdateConfig(cfg, proxy.srv.URL)
	b.List(context.Background())
	if proxy.count() != viaProxy {
		t.Fatal("proxy-url: direct still used the proxy")
	}

	// An invalid proxy fails calls instead of silently going direct.
	cfg.ProxyURL = "ftp://nope"
	b.UpdateConfig(cfg, "")
	before := f.listCalls.Load()
	got := ojson.GetBytes(b.List(context.Background()), "errors.org-a").String()
	if !strings.Contains(got, "invalid proxy-url") || f.listCalls.Load() != before {
		t.Fatalf("invalid proxy: error %q, direct calls %d -> %d", got, before, f.listCalls.Load())
	}

	// Back to the global proxy on reload.
	cfg.ProxyURL = ""
	b.UpdateConfig(cfg, proxy.srv.URL)
	b.List(context.Background())
	if proxy.count() <= viaProxy {
		t.Fatal("global proxy not used again after reload")
	}
}

func TestEffectiveProxyURL(t *testing.T) {
	if got := (config.DevinBridgeConfig{}).EffectiveProxyURL(" socks5://g:1 "); got != "socks5://g:1" {
		t.Fatalf("global fallback = %q", got)
	}
	if got := (config.DevinBridgeConfig{ProxyURL: "direct"}).EffectiveProxyURL("socks5://g:1"); got != "direct" {
		t.Fatalf("override = %q", got)
	}
}

func TestFirstCreateLearnsUserAgentBeforeSending(t *testing.T) {
	f := newFakeDevin(t)
	var version atomic.Value
	version.Store("170.0.1.1")
	var calls atomic.Int32
	versions := fakeChromeVersions(t, &version, &calls)
	opts := testOptions()
	opts.chromeVersionURL = versions.URL
	b := newTestBridge(t, f.bridgeConfig(), opts)
	if _, errCreate := b.Create(context.Background(), "hi", "", nil); errCreate != nil {
		t.Fatal(errCreate)
	}
	if got := f.webappCalls[0].Header.Get("User-Agent"); !strings.Contains(got, "Chrome/170.0.0.0") {
		t.Fatalf("first create sent %q, want the learned Chrome/170 User-Agent", got)
	}
}
