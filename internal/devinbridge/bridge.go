// Package devinbridge drives Devin sessions across several Devin organizations:
// it pools one API key per org, keeps each org under its concurrent-session
// cap, queues creates when every org is full, and persists the queue.
package devinbridge

import (
	"context"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/MoeForge/moego/ojson"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v8/sdk/proxyutil"
	log "github.com/sirupsen/logrus"
)

const (
	defaultMinCreateGap     = time.Second
	defaultDispatchInterval = 5 * time.Second
	defaultChatPollInterval = 2 * time.Second
	// recentHoldTTL is how long a just-created session holds its slot even if
	// the org's session list does not show it yet.
	recentHoldTTL = 2 * time.Minute
	probeCacheTTL = 60 * time.Second
	// defaultMaintenanceInterval is how often the upkeep loop checks the
	// webapp token and the User-Agent.
	defaultMaintenanceInterval = 30 * time.Minute
)

// terminalStatuses are status_enum values that do not hold a slot. Anything
// else that is set (working, blocked, resuming, ...) holds one.
var terminalStatuses = map[string]struct{}{
	"finished":   {},
	"expired":    {},
	"terminated": {},
	"suspended":  {},
	"sleeping":   {},
	"stopped":    {},
}

// Bridge holds the org pool, the slot accounting and the persisted queue.
type Bridge struct {
	cfgMu       sync.RWMutex
	current     config.DevinBridgeConfig
	proxyURL    string
	client      *http.Client // Devin calls, through the configured proxy
	direct      *http.Client // Chrome DevTools on localhost, never proxied
	fixedClient bool

	retryAttempts       int
	retryBackoff        time.Duration
	minCreateGap        time.Duration
	dispatchInterval    time.Duration
	maintenanceInterval time.Duration
	chatPollInterval    time.Duration
	chromeVersionURL    string
	now                 func() time.Time

	store *stateStore

	// createMu serializes slot checks and creates so two callers never take
	// the last free slot of an org at the same time.
	createMu   sync.Mutex
	lastCreate map[string]time.Time

	// inflight is the ticket whose session is being created (0: none).
	inflightMu sync.Mutex
	inflight   int64

	listMu        sync.Mutex
	listCache     map[string]cachedList
	freeSlotCache map[string]cachedFreeSlots
	listCacheTTL  time.Duration

	recentMu sync.Mutex
	recent   map[string]recentSession

	webapp    webappState
	v1Probe   v1Probe
	refreshMu sync.Mutex

	manualMu   sync.Mutex
	lastManual time.Time

	// notFound remembers session ids no org knows, so repeated lookups of a
	// bad id do not each query every org.
	notFoundMu sync.Mutex
	notFound   map[string]time.Time

	waitersMu sync.Mutex
	waiters   map[int64]chan createResult

	kick      chan struct{}
	done      chan struct{}
	closeOnce sync.Once
	wg        sync.WaitGroup
}

type recentSession struct {
	org string
	at  time.Time
}

type v1Probe struct {
	mu        sync.Mutex
	checkedAt time.Time
	status    map[string]string
}

// Options tunes timing; zero values use production defaults.
type Options struct {
	RetryAttempts       int
	RetryBackoff        time.Duration
	MinCreateGap        time.Duration
	DispatchInterval    time.Duration
	MaintenanceInterval time.Duration
	ChatPollInterval    time.Duration
	// ListCacheTTL is how long an org's session list is reused (default 3s; negative disables).
	ListCacheTTL time.Duration
	// HTTPClient replaces both the proxied and the direct client (tests).
	HTTPClient *http.Client
	Now        func() time.Time

	// manualDispatch keeps the background loops off so tests drive them.
	manualDispatch   bool
	chromeVersionURL string
}

// New loads the persisted state and starts the queue dispatcher and the
// upkeep loop. globalProxyURL is requests.proxy-url.
func New(cfg config.DevinBridgeConfig, globalProxyURL, statePath string, opts Options) (*Bridge, error) {
	store, errStore := openStateStore(statePath)
	if errStore != nil {
		return nil, errStore
	}
	b := &Bridge{
		current:             cfg,
		retryAttempts:       opts.RetryAttempts,
		retryBackoff:        opts.RetryBackoff,
		minCreateGap:        opts.MinCreateGap,
		dispatchInterval:    opts.DispatchInterval,
		maintenanceInterval: opts.MaintenanceInterval,
		chatPollInterval:    opts.ChatPollInterval,
		chromeVersionURL:    opts.chromeVersionURL,
		now:                 opts.Now,
		store:               store,
		lastCreate:          make(map[string]time.Time),
		listCache:           make(map[string]cachedList),
		freeSlotCache:       make(map[string]cachedFreeSlots),
		notFound:            make(map[string]time.Time),
		listCacheTTL:        opts.ListCacheTTL,
		recent:              make(map[string]recentSession),
		waiters:             make(map[int64]chan createResult),
		kick:                make(chan struct{}, 1),
		done:                make(chan struct{}),
	}
	if opts.HTTPClient != nil {
		b.client, b.direct, b.fixedClient = opts.HTTPClient, opts.HTTPClient, true
	} else {
		b.direct = &http.Client{Transport: proxyutil.NewDirectTransport(), CheckRedirect: noRedirects}
		b.setProxy(cfg.EffectiveProxyURL(globalProxyURL))
	}
	if b.retryAttempts <= 0 {
		b.retryAttempts = defaultRetryAttempts
	}
	if b.retryBackoff <= 0 {
		b.retryBackoff = defaultRetryBackoff
	}
	if b.minCreateGap < 0 {
		b.minCreateGap = 0
	} else if b.minCreateGap == 0 {
		b.minCreateGap = defaultMinCreateGap
	}
	if b.dispatchInterval <= 0 {
		b.dispatchInterval = defaultDispatchInterval
	}
	if b.maintenanceInterval <= 0 {
		b.maintenanceInterval = defaultMaintenanceInterval
	}
	if b.chatPollInterval <= 0 {
		b.chatPollInterval = defaultChatPollInterval
	}
	if b.listCacheTTL == 0 {
		b.listCacheTTL = defaultListCacheTTL
	}
	if b.chromeVersionURL == "" {
		b.chromeVersionURL = defaultChromeVersionURL
	}
	if b.now == nil {
		b.now = time.Now
	}
	if !opts.manualDispatch {
		b.wg.Add(2)
		go b.dispatchLoop()
		go b.maintenanceLoop()
	}
	return b, nil
}

// setProxy rebuilds the Devin client when the proxy setting changes. An
// invalid setting fails every Devin call rather than silently going direct.
func (b *Bridge) setProxy(raw string) {
	b.cfgMu.Lock()
	defer b.cfgMu.Unlock()
	if b.fixedClient || (b.client != nil && raw == b.proxyURL) {
		return
	}
	b.proxyURL = raw
	defer func() { b.client.CheckRedirect = noRedirects }()
	transport, mode, errBuild := proxyutil.BuildHTTPTransport(raw)
	switch {
	case errBuild != nil:
		log.WithError(errBuild).Errorf("devin bridge: invalid proxy-url %s; Devin calls will fail until it is fixed", proxyutil.Redact(raw))
		b.client = &http.Client{Transport: failingTransport{err: fmt.Errorf("invalid proxy-url %s: %w", proxyutil.Redact(raw), errBuild)}}
	case transport == nil:
		// No proxy configured: behave like the standard client (environment proxies apply).
		b.client = &http.Client{Transport: http.DefaultTransport.(*http.Transport).Clone()}
	default:
		b.client = &http.Client{Transport: transport}
		if mode == proxyutil.ModeProxy {
			log.Infof("devin bridge: Devin calls go through %s", proxyutil.Redact(raw))
		}
	}
}

// noRedirects stops the client at a redirect: following one could send the
// Authorization header or a request body to a downgraded or different host.
func noRedirects(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }

type failingTransport struct{ err error }

func (t failingTransport) RoundTrip(*http.Request) (*http.Response, error) { return nil, t.err }

func (b *Bridge) httpClient() *http.Client {
	b.cfgMu.RLock()
	defer b.cfgMu.RUnlock()
	return b.client
}

// UpdateConfig swaps the org pool, limits and proxy. The state file stays the
// one the bridge was opened with.
func (b *Bridge) UpdateConfig(cfg config.DevinBridgeConfig, globalProxyURL string) {
	b.cfgMu.Lock()
	seedChanged := strings.TrimSpace(b.current.WebappToken) != strings.TrimSpace(cfg.WebappToken)
	b.current = cfg
	b.cfgMu.Unlock()
	b.setProxy(cfg.EffectiveProxyURL(globalProxyURL))
	if seedChanged && strings.TrimSpace(cfg.WebappToken) != "" {
		// A newly configured token replaces an older one refreshed from Chrome.
		b.store.setWebappToken("", time.Time{})
	}
	b.webapp.invalidate()
	b.v1Probe.mu.Lock()
	b.v1Probe.checkedAt = time.Time{}
	b.v1Probe.mu.Unlock()
}

// Close stops the background loops and releases long-poll waiters.
func (b *Bridge) Close() {
	b.closeOnce.Do(func() {
		close(b.done)
		b.wg.Wait()
	})
}

func (b *Bridge) cfg() config.DevinBridgeConfig {
	b.cfgMu.RLock()
	defer b.cfgMu.RUnlock()
	return b.current
}

func (b *Bridge) orgByName(name string) (config.DevinBridgeOrg, bool) {
	for _, org := range b.cfg().ActiveOrgs() {
		if org.Name == name || org.OrgID == name {
			return org, true
		}
	}
	return config.DevinBridgeOrg{}, false
}

func (b *Bridge) orgNames() []string {
	orgs := b.cfg().ActiveOrgs()
	names := make([]string, 0, len(orgs))
	for _, org := range orgs {
		names = append(names, org.Name)
	}
	return names
}

// validSessionID accepts devin-<8..64 lowercase hex>, so ids are safe to put in URL paths.
func validSessionID(id string) bool {
	hex, ok := strings.CutPrefix(id, "devin-")
	if !ok || len(hex) < 8 || len(hex) > 64 {
		return false
	}
	for i := 0; i < len(hex); i++ {
		c := hex[i]
		if (c < '0' || c > '9') && (c < 'a' || c > 'f') {
			return false
		}
	}
	return true
}

// isSessionToken reports whether apiKey is a Devin CLI/OAuth session token
// (which authenticates against the org-scoped v3 API rather than v1).
func isSessionToken(apiKey string) bool {
	return strings.HasPrefix(apiKey, "devin-session-token$")
}

// sessionHoldsSlot reports whether a session from the v1 or v3 list counts
// against its org's cap. Blocked sessions (waiting on user input) hold a slot.
func sessionHoldsSlot(session ojson.Result) bool {
	status := strings.ToLower(strings.TrimSpace(session.Get("status").String()))
	detail := strings.ToLower(strings.TrimSpace(session.Get("status_detail").String()))
	if status == "running" {
		return detail != "finished"
	}
	if status == "new" || status == "claimed" || status == "resuming" {
		return true
	}
	statusEnum := strings.ToLower(strings.TrimSpace(session.Get("status_enum").String()))
	if statusEnum == "" {
		return false
	}
	_, terminal := terminalStatuses[statusEnum]
	return !terminal
}

// listOrgSessions returns the raw session objects of one org.
func (b *Bridge) listOrgSessions(ctx context.Context, org config.DevinBridgeOrg) ([]ojson.Result, error) {
	path := "/v1/sessions?limit=100"
	field := "sessions"
	if isSessionToken(org.APIKey) {
		path = "/v3/organizations/" + org.OrgID + "/sessions?first=100"
		field = "items"
	}
	resp := b.v1(ctx, org.APIKey, http.MethodGet, path, nil, b.retryAttempts)
	if !resp.ok() {
		return nil, fmt.Errorf("list sessions of %s: %s", org.Name, resp.detail())
	}
	sessions := ojson.GetBytes(resp.Body, field)
	if !sessions.IsArray() {
		return nil, fmt.Errorf("list sessions of %s: response has no %s array", org.Name, field)
	}
	return sessions.Array(), nil
}

func (b *Bridge) getOrgSession(ctx context.Context, org config.DevinBridgeOrg, id string, attempts int) upstreamResponse {
	path := "/v1/session/" + id
	if isSessionToken(org.APIKey) {
		path = "/v3/organizations/" + org.OrgID + "/sessions/" + v3SessionID(id)
	}
	return b.v1(ctx, org.APIKey, http.MethodGet, path, nil, attempts)
}

// normalizeSessionID ensures a session id has the "devin-" prefix for consistent matching.
func normalizeSessionID(id string) string {
	if id == "" || strings.HasPrefix(id, "devin-") {
		return id
	}
	return "devin-" + id
}

// v3SessionID strips the "devin-" prefix for Devin v3 organization session endpoints.
func v3SessionID(id string) string {
	return strings.TrimPrefix(id, "devin-")
}

// freeSlotStatus reads Devin's authoritative per-org Free slot count from
// /toggleable-agent-versions when FreeOnly is enabled. Results are cached for
// listCacheTTL and invalidated by invalidateList. unsupported is true only when
// FreeOnly is disabled or the endpoint returns 404 (e.g. test fakes).
func (b *Bridge) freeSlotStatus(ctx context.Context, org config.DevinBridgeOrg) (active, limit int, eligible, unsupported bool, err error) {
	if !b.cfg().FreeOnly {
		return 0, 0, false, true, nil
	}
	var entry cachedFreeSlots
	var hit bool
	if b.listCacheTTL > 0 {
		b.listMu.Lock()
		e, ok := b.freeSlotCache[org.Name]
		b.listMu.Unlock()
		if ok && b.now().Sub(e.at) < b.listCacheTTL {
			entry, hit = e, true
		}
	}
	if !hit {
		resp := b.v1(ctx, org.APIKey, http.MethodGet, "/toggleable-agent-versions?locale=en", nil, 1)
		if resp.Status == http.StatusNotFound {
			entry = cachedFreeSlots{at: b.now(), unsupported: true}
			if b.listCacheTTL > 0 {
				b.listMu.Lock()
				b.freeSlotCache[org.Name] = entry
				b.listMu.Unlock()
			}
			return 0, 0, false, true, nil
		}
		if !resp.ok() {
			return 0, 0, false, false, fmt.Errorf("free slot status of %s: %s", org.Name, resp.detail())
		}
		parsed := ojson.ParseBytes(resp.Body)
		if !parsed.Get("free_for_teams_eligible").Exists() {
			return 0, 0, false, false, fmt.Errorf("free slot status of %s: response missing free_for_teams_eligible", org.Name)
		}
		listed := make(map[string]struct{})
		for _, sid := range parsed.Get("free_for_teams_slot_devin_ids").Array() {
			listed[normalizeSessionID(sid.String())] = struct{}{}
		}
		limitVal := -1
		if v := parsed.Get("free_for_teams_limit"); v.Exists() && v.Type == ojson.Number {
			limitVal = int(v.Int())
		}
		entry = cachedFreeSlots{
			at:       b.now(),
			active:   int(parsed.Get("free_for_teams_active").Int()),
			limit:    limitVal,
			eligible: parsed.Get("free_for_teams_eligible").Bool(),
			listed:   listed,
		}
		if b.listCacheTTL > 0 {
			b.listMu.Lock()
			b.freeSlotCache[org.Name] = entry
			b.listMu.Unlock()
		}
	}
	if entry.unsupported {
		return 0, 0, false, true, nil
	}
	active = entry.active
	now := b.now()
	b.recentMu.Lock()
	for id, rec := range b.recent {
		if now.Sub(rec.at) > recentHoldTTL {
			delete(b.recent, id)
			continue
		}
		if rec.org != org.Name {
			continue
		}
		if _, seen := entry.listed[normalizeSessionID(id)]; !seen {
			active++
		}
	}
	b.recentMu.Unlock()
	return active, entry.limit, entry.eligible, false, nil
}

// orgSlotCount returns the active session count, effective capacity, and slot
// source for org. When FreeOnly is enabled, /toggleable-agent-versions is
// authoritative (failing closed on non-404 errors) and effective capacity is
// clamped to min(cfg.SessionCap(org), free_for_teams_limit).
func (b *Bridge) orgSlotCount(ctx context.Context, org config.DevinBridgeOrg) (int, int, string, error) {
	capLimit := b.cfg().SessionCap(org)
	source := ""
	if b.cfg().FreeOnly {
		active, limit, eligible, unsupported, errFree := b.freeSlotStatus(ctx, org)
		if errFree != nil {
			return 0, capLimit, "toggleable-agent-versions", errFree
		}
		if !unsupported {
			if limit >= 0 && limit < capLimit {
				capLimit = limit
			}
			if !eligible {
				return capLimit, capLimit, "toggleable-agent-versions", nil
			}
			return active, capLimit, "toggleable-agent-versions", nil
		}
		source = "list-fallback"
	}
	sessions, errList := b.cachedOrgSessions(ctx, org)
	if errList != nil {
		return 0, capLimit, source, errList
	}
	listed := make(map[string]struct{}, len(sessions))
	active := 0
	for _, session := range sessions {
		listed[normalizeSessionID(session.Get("session_id").String())] = struct{}{}
		if sessionHoldsSlot(session) {
			active++
		}
	}
	now := b.now()
	b.recentMu.Lock()
	for id, rec := range b.recent {
		if now.Sub(rec.at) > recentHoldTTL {
			delete(b.recent, id)
			continue
		}
		if rec.org != org.Name {
			continue
		}
		if _, seen := listed[normalizeSessionID(id)]; !seen {
			active++
		}
	}
	b.recentMu.Unlock()
	return active, capLimit, source, nil
}

// activeCount counts the sessions holding a slot in one org.
func (b *Bridge) activeCount(ctx context.Context, org config.DevinBridgeOrg) (int, error) {
	active, _, _, errCount := b.orgSlotCount(ctx, org)
	return active, errCount
}

// OrgSlots is the slot state of one org.
type OrgSlots struct {
	OrgID          string     `json:"org_id"`
	Cap            int        `json:"cap"`
	Active         *int       `json:"active"`
	Free           *int       `json:"free"`
	FreeSlotSource string     `json:"free_slot_source,omitempty"`
	Stopped        bool       `json:"stopped,omitempty"`
	StoppedReason  string     `json:"stopped_reason,omitempty"`
	StoppedAt      *time.Time `json:"stopped_at,omitempty"`
	Error          string     `json:"error,omitempty"`
}

// OrgsStatus returns the slot state of every org.
func (b *Bridge) OrgsStatus(ctx context.Context) map[string]OrgSlots {
	cfg := b.cfg()
	stoppedOrgs := b.store.stoppedOrgs()
	out := make(map[string]OrgSlots)
	for _, org := range cfg.ActiveOrgs() {
		slots := OrgSlots{OrgID: org.OrgID, Cap: cfg.SessionCap(org)}
		rec, stopped := stoppedOrgs[org.Name]
		if stopped {
			slots.Stopped = true
			slots.StoppedReason = rec.Reason
			if !rec.At.IsZero() {
				at := rec.At
				slots.StoppedAt = &at
			}
		}
		n, capLimit, source, errCount := b.orgSlotCount(ctx, org)
		slots.Cap = capLimit
		slots.FreeSlotSource = source
		if errCount != nil {
			slots.Error = errCount.Error()
		} else {
			free := max(0, slots.Cap-n)
			if stopped {
				free = 0
			}
			slots.Active, slots.Free = &n, &free
		}
		out[org.Name] = slots
	}
	return out
}

// Halt activates the global kill switch so no new sessions start.
func (b *Bridge) Halt(reason string) {
	reason = strings.TrimSpace(reason)
	if reason == "" {
		reason = "halted by operator"
	}
	b.store.setHalted(true, reason, b.now())
	log.WithFields(log.Fields{"model": b.modelID(), "reason": reason}).Warn("devin bridge: kill switch activated")
}

// Resume clears the global kill switch.
func (b *Bridge) Resume() {
	b.store.setHalted(false, "", time.Time{})
	log.WithFields(log.Fields{"model": b.modelID()}).Info("devin bridge: kill switch cleared")
	b.wake()
}

// ResumeOrg clears a refusal stop on one org (matched by slug or org_id) so
// new sessions can start in it again.
func (b *Bridge) ResumeOrg(orgName string) *apiError {
	org, ok := b.orgByName(orgName)
	if !ok {
		return b.unknownOrg(orgName)
	}
	b.store.resumeOrg(org.Name)
	log.WithFields(log.Fields{"org": org.Name, "model": b.modelID()}).Info("devin bridge: resumed stopped org")
	b.wake()
	return nil
}

// ResumeAllOrgs clears refusal stops on every stopped org.
func (b *Bridge) ResumeAllOrgs() int {
	stopped := b.store.stoppedOrgs()
	count := 0
	for name := range stopped {
		if b.store.resumeOrg(name) {
			count++
		}
	}
	if count > 0 {
		log.WithFields(log.Fields{"count": count, "model": b.modelID()}).Info("devin bridge: resumed all stopped orgs")
		b.wake()
	}
	return count
}

// pickOrg returns the org with the most free slots, or false when all are full,
// stopped, or unreadable.
func (b *Bridge) pickOrg(ctx context.Context) (config.DevinBridgeOrg, bool) {
	cfg := b.cfg()
	var best config.DevinBridgeOrg
	bestFree := 0
	for _, org := range cfg.ActiveOrgs() {
		if _, stopped := b.store.stoppedOrg(org.Name); stopped {
			continue
		}
		n, capLimit, _, errCount := b.orgSlotCount(ctx, org)
		if errCount != nil {
			continue
		}
		if free := capLimit - n; free > bestFree {
			best, bestFree = org, free
		}
	}
	return best, bestFree > 0
}

func (b *Bridge) rememberRecent(id, org string) {
	b.recentMu.Lock()
	b.recent[id] = recentSession{org: org, at: b.now()}
	b.recentMu.Unlock()
}

func (b *Bridge) forgetRecent(id string) {
	b.recentMu.Lock()
	delete(b.recent, id)
	b.recentMu.Unlock()
}

// notFoundTTL is how long an id no org knows is answered 404 without asking Devin.
const notFoundTTL = 30 * time.Second

// orgFor finds the org that owns a session: first from the stored map, then by
// asking each org once. When it had to ask, it also returns the session record.
func (b *Bridge) orgFor(ctx context.Context, id string) (config.DevinBridgeOrg, []byte, *apiError) {
	if name, ok := b.store.sessionOrg(id); ok {
		if org, okOrg := b.orgByName(name); okOrg {
			return org, nil, nil
		}
	}
	notFound := newAPIError(http.StatusNotFound, "session not found in any org")
	b.notFoundMu.Lock()
	at, missing := b.notFound[id]
	b.notFoundMu.Unlock()
	if missing && b.now().Sub(at) < notFoundTTL {
		return config.DevinBridgeOrg{}, nil, notFound
	}
	var failures []string
	for _, org := range b.cfg().ActiveOrgs() {
		resp := b.getOrgSession(ctx, org, id, 1)
		if resp.ok() {
			b.store.rememberSession(id, org.Name)
			return org, resp.Body, nil
		}
		if resp.Err != nil || resp.Status >= 500 {
			failures = append(failures, org.Name+": "+resp.detail())
		}
	}
	if len(failures) > 0 {
		return config.DevinBridgeOrg{}, nil, newAPIError(http.StatusBadGateway, "could not look up session: "+strings.Join(failures, "; "))
	}
	b.notFoundMu.Lock()
	now := b.now()
	for k, t := range b.notFound {
		if now.Sub(t) >= notFoundTTL {
			delete(b.notFound, k)
		}
	}
	if len(b.notFound) < 10000 {
		b.notFound[id] = now
	}
	b.notFoundMu.Unlock()
	return config.DevinBridgeOrg{}, nil, notFound
}

// apiError is an error with the HTTP status the route should return.
type apiError struct {
	Status     int
	Detail     string
	Code       string
	Extra      map[string]any
	RetryAfter time.Duration
	Retryable  bool
}

func newAPIError(status int, detail string) *apiError {
	return &apiError{Status: status, Detail: detail}
}

func (e *apiError) Error() string { return e.Detail }

// upstreamError maps a failed upstream call to a route error: upstream 4xx
// passes through, network errors and 5xx become 502.
func upstreamError(resp upstreamResponse) *apiError {
	status := resp.Status
	if resp.Err != nil || status < 400 || status >= 500 {
		status = http.StatusBadGateway
	}
	return newAPIError(status, resp.detail())
}

// withOrg returns an upstream JSON object with an "org" field added; a body
// that is not a JSON object is wrapped as {"org":..., "upstream": <raw>}.
func withOrg(body []byte, org string) []byte {
	parsed := ojson.ParseBytes(body)
	var doc *ojson.Doc
	if parsed.IsObject() {
		doc = ojson.NewDoc(body)
	} else {
		doc = ojson.NewDocString(`{}`)
		if len(strings.TrimSpace(string(body))) > 0 {
			_ = doc.Set("upstream", string(body))
		}
	}
	_ = doc.Set("org", org)
	return doc.Bytes()
}

// Detail returns one session's full record, including its message history.
func (b *Bridge) Detail(ctx context.Context, id string) ([]byte, *apiError) {
	if !validSessionID(id) {
		return nil, newAPIError(http.StatusBadRequest, "invalid session id")
	}
	org, record, errOrg := b.orgFor(ctx, id)
	if errOrg != nil {
		return nil, errOrg
	}
	if record != nil {
		return withOrg(record, org.Name), nil
	}
	resp := b.getOrgSession(ctx, org, id, b.retryAttempts)
	if !resp.ok() {
		return nil, upstreamError(resp)
	}
	return withOrg(resp.Body, org.Name), nil
}

// Message sends a follow-up message to a session.
func (b *Bridge) Message(ctx context.Context, id, text string) ([]byte, *apiError) {
	if !validSessionID(id) {
		return nil, newAPIError(http.StatusBadRequest, "invalid session id")
	}
	if strings.TrimSpace(text) == "" {
		return nil, newAPIError(http.StatusBadRequest, "message must be a non-empty string")
	}
	if len(text) > maxPromptBytes {
		return nil, newAPIError(http.StatusBadRequest, fmt.Sprintf("message exceeds %d bytes", maxPromptBytes))
	}
	org, _, errOrg := b.orgFor(ctx, id)
	if errOrg != nil {
		return nil, errOrg
	}
	// A message is not idempotent. Count the session's user messages first;
	// after a network error or 5xx, resend only when the count shows the
	// message did not arrive. If that cannot be told, stop and say so.
	path := "/v1/session/" + id + "/message"
	if isSessionToken(org.APIKey) {
		path = "/v3/organizations/" + org.OrgID + "/sessions/" + v3SessionID(id) + "/messages"
	}
	payload := map[string]string{"message": text}
	baseline, known := b.userMessages(ctx, org, id)
	resp := b.v1(ctx, org.APIKey, http.MethodPost, path, payload, 1)
	for attempt := 1; attempt < b.retryAttempts && (resp.Err != nil || resp.Status >= 500); attempt++ {
		if !known || !b.sleep(ctx, b.retryBackoff<<(attempt-1)) {
			break
		}
		now, ok := b.userMessages(ctx, org, id)
		if !ok {
			return nil, newAPIError(http.StatusBadGateway, "sending the message failed ("+resp.short()+") and Devin could not be asked whether it arrived; check GET /v1/devin/sessions/"+id+" before sending it again")
		}
		if len(now) > len(baseline) && now[len(now)-1] == text {
			log.Warnf("devin bridge: message to %s answered %s but was delivered; not resending", id, resp.short())
			return withOrg([]byte(`{}`), org.Name), nil
		}
		resp = b.v1(ctx, org.APIKey, http.MethodPost, path, payload, 1)
	}
	if !resp.ok() {
		return nil, upstreamError(resp)
	}
	return withOrg(resp.Body, org.Name), nil
}

// userMessages returns the texts of a session's user messages, oldest first.
func (b *Bridge) userMessages(ctx context.Context, org config.DevinBridgeOrg, id string) ([]string, bool) {
	if isSessionToken(org.APIKey) {
		resp := b.v1(ctx, org.APIKey, http.MethodGet, "/v3/organizations/"+org.OrgID+"/sessions/"+v3SessionID(id)+"/messages", nil, 1)
		if !resp.ok() {
			return nil, false
		}
		var out []string
		for _, m := range ojson.GetBytes(resp.Body, "items").Array() {
			src := strings.ToLower(m.Get("source").String())
			kind := strings.ToLower(m.Get("type").String())
			if src == "user" || (src == "" && (kind == "" || strings.Contains(kind, "user"))) {
				out = append(out, m.Get("message").String())
			}
		}
		return out, true
	}
	resp := b.v1(ctx, org.APIKey, http.MethodGet, "/v1/session/"+id, nil, 1)
	if !resp.ok() {
		return nil, false
	}
	var out []string
	for _, m := range ojson.GetBytes(resp.Body, "messages").Array() {
		if kind := m.Get("type").String(); kind == "" || strings.Contains(kind, "user") {
			out = append(out, m.Get("message").String())
		}
	}
	return out, true
}

// Terminate ends a session.
func (b *Bridge) Terminate(ctx context.Context, id string) ([]byte, *apiError) {
	if !validSessionID(id) {
		return nil, newAPIError(http.StatusBadRequest, "invalid session id")
	}
	org, _, errOrg := b.orgFor(ctx, id)
	if errOrg != nil {
		return nil, errOrg
	}
	method := http.MethodDelete
	path := "/v1/sessions/" + id
	if isSessionToken(org.APIKey) {
		path = "/v3/organizations/" + org.OrgID + "/sessions/" + v3SessionID(id)
	}
	resp := b.v1(ctx, org.APIKey, method, path, nil, b.retryAttempts)
	if !resp.ok() {
		return nil, upstreamError(resp)
	}
	b.forgetRecent(id)
	b.invalidateList(org.Name)
	return withOrg(resp.Body, org.Name), nil
}

// List returns every org's sessions, each tagged with its org. Orgs whose list
// call failed are reported under "errors" instead of being dropped silently.
func (b *Bridge) List(ctx context.Context) []byte {
	doc := ojson.NewDocString(`{"sessions":[]}`)
	for _, org := range b.cfg().ActiveOrgs() {
		sessions, errList := b.cachedOrgSessions(ctx, org)
		if errList != nil {
			_ = doc.Set("errors."+ojson.Escape(org.Name), errList.Error())
			continue
		}
		for _, session := range sessions {
			_ = doc.SetRawBytes("sessions.-1", withOrg([]byte(session.Raw), org.Name))
		}
	}
	return doc.Bytes()
}
