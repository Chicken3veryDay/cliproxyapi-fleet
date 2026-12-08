package auth

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/subtle"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"strings"
	"sync"
	"time"

	"github.com/MoeForge/moego/json"
	internalconfig "github.com/router-for-me/CLIProxyAPI/v8/internal/config"
	log "github.com/sirupsen/logrus"
)

// Cross-machine design: one proxy (the coordinator) owns the queue of every
// shared account and serves slot leases on a dedicated listener. A peer proxy
// takes each slot from the coordinator, so both proxies' sessions wait in one
// fair queue and adapt one limit. When the coordinator cannot be reached the
// peer uses its own local queue at once and retries the coordinator after a
// short back-off, so the peer never fails because the coordinator is off.

const (
	coordinatorAcquirePath   = "/v1/concurrency/acquire"
	coordinatorReleasePath   = "/v1/concurrency/release"
	coordinatorRenewPath     = "/v1/concurrency/renew"
	coordinatorStatusPath    = "/v1/concurrency"
	coordinatorDownBackoff   = 15 * time.Second
	coordinatorControlBudget = 10 * time.Second
	coordinatorRenewInterval = 20 * time.Second
	coordinatorMaxBody       = 64 << 10
)

var errCoordinatorDown = errors.New("concurrency coordinator unavailable")

type coordinatorAcquireRequest struct {
	Pool         string        `json:"pool"`
	Provider     string        `json:"provider"`
	Session      string        `json:"session"`
	Holder       string        `json:"holder"`
	DevinFreezes []DevinFreeze `json:"devin_freezes,omitempty"`
}

type coordinatorAcquireResponse struct {
	Lease        string        `json:"lease"`
	Limit        int           `json:"limit"`
	Unlimited    bool          `json:"unlimited,omitempty"`
	DevinFreezes []DevinFreeze `json:"devin_freezes,omitempty"`
}

type coordinatorReleaseRequest struct {
	Lease   string `json:"lease"`
	Outcome string `json:"outcome"`
}

type coordinatorRenewRequest struct {
	Leases       []string      `json:"leases"`
	DevinFreezes []DevinFreeze `json:"devin_freezes,omitempty"`
}

type coordinatorRenewResponse struct {
	Unknown      []string      `json:"unknown,omitempty"`
	DevinFreezes []DevinFreeze `json:"devin_freezes,omitempty"`
}

// CoordinatorStatus describes the peer proxy's link to its coordinator.
type CoordinatorStatus struct {
	URL        string    `json:"url"`
	Holder     string    `json:"holder"`
	Up         bool      `json:"up"`
	DownUntil  time.Time `json:"down_until,omitzero"`
	LastError  string    `json:"last_error,omitempty"`
	HeldLeases int       `json:"held_leases"`
	Fallbacks  uint64    `json:"local_fallbacks"`
}

// concurrencyCoordinatorClient takes slots from a coordinator proxy.
type concurrencyCoordinatorClient struct {
	cfg    internalconfig.ConcurrencyCoordinatorClientConfig
	base   string
	holder string
	client *http.Client
	queue  *concurrencyQueue

	mu        sync.Mutex
	downUntil time.Time
	lastErr   string
	fallbacks uint64
	leases    map[string]*remoteSlotLease
	stop      chan struct{}
	// exchange shares Devin free-model refusals with the coordinator; kick
	// asks the renew loop to send a new one at once.
	exchange devinFreezeExchange
	kick     chan struct{}
}

type remoteSlotLease struct {
	client *concurrencyCoordinatorClient
	id     string
	once   sync.Once
}

func (c *concurrencyCoordinatorClient) reconfigure(cfg internalconfig.ConcurrencyCoordinatorClientConfig, queue *concurrencyQueue) *concurrencyCoordinatorClient {
	base := strings.TrimRight(strings.TrimSpace(cfg.URL), "/")
	if c != nil && base == c.base && cfg.Key == c.cfg.Key && cfg.Holder == c.cfg.Holder && cfg.EffectiveConnectTimeout() == c.cfg.EffectiveConnectTimeout() {
		c.mu.Lock()
		c.cfg = cfg
		c.mu.Unlock()
		return c
	}
	if c != nil {
		c.close()
	}
	if base == "" {
		return nil
	}
	holder := strings.TrimSpace(cfg.Holder)
	if holder == "" {
		holder, _ = os.Hostname()
	}
	dialer := &net.Dialer{Timeout: cfg.EffectiveConnectTimeout()}
	client := &concurrencyCoordinatorClient{
		cfg:    cfg,
		base:   base,
		holder: holder,
		queue:  queue,
		client: &http.Client{Transport: &http.Transport{
			DialContext:         dialer.DialContext,
			MaxIdleConnsPerHost: 64,
			IdleConnTimeout:     90 * time.Second,
		}},
		leases: make(map[string]*remoteSlotLease),
		stop:   make(chan struct{}),
		kick:   make(chan struct{}, 1),
	}
	go client.renewLoop()
	log.Infof("concurrency queue: taking shared slots from coordinator %s as %q", base, holder)
	return client
}

func (c *concurrencyCoordinatorClient) setExchange(exchange devinFreezeExchange) {
	c.mu.Lock()
	c.exchange = exchange
	c.mu.Unlock()
}

func (c *concurrencyCoordinatorClient) currentExchange() devinFreezeExchange {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.exchange
}

func (c *concurrencyCoordinatorClient) outgoingFreezes() []DevinFreeze {
	if exchange := c.currentExchange(); exchange != nil {
		return exchange.devinFreezesForPeer()
	}
	return nil
}

func (c *concurrencyCoordinatorClient) mergeFreezes(freezes []DevinFreeze) {
	if len(freezes) == 0 {
		return
	}
	if exchange := c.currentExchange(); exchange != nil {
		exchange.mergePeerDevinFreezes(freezes)
	}
}

// kickSync sends this hub's refusals to the coordinator without waiting for
// the next renew tick.
func (c *concurrencyCoordinatorClient) kickSync() {
	if c == nil {
		return
	}
	select {
	case c.kick <- struct{}{}:
	default:
	}
}

func (c *concurrencyCoordinatorClient) close() {
	if c == nil {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	select {
	case <-c.stop:
	default:
		close(c.stop)
	}
}

func (c *concurrencyCoordinatorClient) now() time.Time {
	if c.queue != nil && c.queue.now != nil {
		return c.queue.now()
	}
	return time.Now()
}

func (c *concurrencyCoordinatorClient) markDown(err error) {
	c.mu.Lock()
	wasUp := c.downUntil.IsZero() || !c.now().Before(c.downUntil)
	c.downUntil = c.now().Add(coordinatorDownBackoff)
	c.lastErr = err.Error()
	c.fallbacks++
	c.mu.Unlock()
	if wasUp {
		log.Warnf("concurrency queue: coordinator %s unavailable, using the local queue for %s: %v", c.base, coordinatorDownBackoff, err)
	}
}

func (c *concurrencyCoordinatorClient) acquire(ctx context.Context, pool, provider, session string) (slotRelease, error) {
	c.mu.Lock()
	if c.now().Before(c.downUntil) {
		c.fallbacks++
		c.mu.Unlock()
		return nil, errCoordinatorDown
	}
	c.mu.Unlock()
	if ctx == nil {
		ctx = context.Background()
	}
	body, errEncode := json.Marshal(coordinatorAcquireRequest{Pool: pool, Provider: provider, Session: c.holder + "/" + session, Holder: c.holder, DevinFreezes: c.outgoingFreezes()})
	if errEncode != nil {
		return nil, errEncode
	}
	var resp coordinatorAcquireResponse
	if errPost := c.post(ctx, coordinatorAcquirePath, body, &resp); errPost != nil {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		c.markDown(errPost)
		return nil, errPost
	}
	c.mu.Lock()
	c.downUntil = time.Time{}
	c.lastErr = ""
	c.mu.Unlock()
	c.mergeFreezes(resp.DevinFreezes)
	if resp.Unlimited || resp.Lease == "" {
		return noopSlotRelease{}, nil
	}
	lease := &remoteSlotLease{client: c, id: resp.Lease}
	c.mu.Lock()
	c.leases[lease.id] = lease
	c.mu.Unlock()
	if ctx.Err() != nil {
		lease.Release(slotOutcomeNeutral)
		return nil, ctx.Err()
	}
	return lease, nil
}

func (c *concurrencyCoordinatorClient) post(ctx context.Context, path string, body []byte, out any) error {
	req, errReq := http.NewRequestWithContext(ctx, http.MethodPost, c.base+path, bytes.NewReader(body))
	if errReq != nil {
		return errReq
	}
	req.Header.Set("Content-Type", "application/json")
	if key := strings.TrimSpace(c.cfg.Key); key != "" {
		req.Header.Set("Authorization", "Bearer "+key)
	}
	resp, errDo := c.client.Do(req)
	if errDo != nil {
		return errDo
	}
	defer func() {
		if errClose := resp.Body.Close(); errClose != nil {
			log.Debugf("concurrency queue: close coordinator response: %v", errClose)
		}
	}()
	raw, errRead := io.ReadAll(io.LimitReader(resp.Body, coordinatorMaxBody))
	if errRead != nil {
		return errRead
	}
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("coordinator %s: status %d: %s", path, resp.StatusCode, strings.TrimSpace(string(raw)))
	}
	if out == nil {
		return nil
	}
	return json.Unmarshal(raw, out)
}

func (l *remoteSlotLease) Release(outcome slotOutcome) {
	if l == nil || l.client == nil {
		return
	}
	l.once.Do(func() {
		c := l.client
		c.mu.Lock()
		delete(c.leases, l.id)
		c.mu.Unlock()
		body, errEncode := json.Marshal(coordinatorReleaseRequest{Lease: l.id, Outcome: outcome.String()})
		if errEncode != nil {
			return
		}
		go func() {
			ctx, cancel := context.WithTimeout(context.Background(), coordinatorControlBudget)
			defer cancel()
			if errPost := c.post(ctx, coordinatorReleasePath, body, nil); errPost != nil {
				log.Debugf("concurrency queue: release lease at coordinator (it expires on its own): %v", errPost)
			}
		}()
	})
}

func (c *concurrencyCoordinatorClient) renewLoop() {
	ticker := time.NewTicker(coordinatorRenewInterval)
	defer ticker.Stop()
	for {
		select {
		case <-c.stop:
			return
		case <-ticker.C:
			c.renewOnce()
		case <-c.kick:
			c.renewOnce()
		}
	}
}

func (c *concurrencyCoordinatorClient) renewOnce() {
	c.mu.Lock()
	ids := make([]string, 0, len(c.leases))
	for id := range c.leases {
		ids = append(ids, id)
	}
	c.mu.Unlock()
	freezes := c.outgoingFreezes()
	// With no lease to renew the call still runs when refusals are shared, so
	// both hubs learn of each other's within one tick.
	if len(ids) == 0 && c.currentExchange() == nil {
		return
	}
	body, errEncode := json.Marshal(coordinatorRenewRequest{Leases: ids, DevinFreezes: freezes})
	if errEncode != nil {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), coordinatorControlBudget)
	defer cancel()
	// The heartbeat runs even with no lease, so a hung coordinator must not
	// keep a closed client's renew loop alive.
	go func() {
		select {
		case <-c.stop:
			cancel()
		case <-ctx.Done():
		}
	}()
	var resp coordinatorRenewResponse
	if errPost := c.post(ctx, coordinatorRenewPath, body, &resp); errPost != nil {
		log.Debugf("concurrency queue: renew %d leases: %v", len(ids), errPost)
		return
	}
	c.mergeFreezes(resp.DevinFreezes)
	if len(resp.Unknown) > 0 {
		log.Warnf("concurrency queue: coordinator no longer knows %d of our leases (expired or restarted)", len(resp.Unknown))
	}
}

func (c *concurrencyCoordinatorClient) status() CoordinatorStatus {
	c.mu.Lock()
	defer c.mu.Unlock()
	return CoordinatorStatus{
		URL:        c.base,
		Holder:     c.holder,
		Up:         c.downUntil.IsZero() || !c.now().Before(c.downUntil),
		DownUntil:  c.downUntil,
		LastError:  c.lastErr,
		HeldLeases: len(c.leases),
		Fallbacks:  c.fallbacks,
	}
}

type noopSlotRelease struct{}

func (noopSlotRelease) Release(slotOutcome) {}

// concurrencyLeaseServer hands out slots of this proxy's queue to peers.
type concurrencyLeaseServer struct {
	manager *Manager
	listen  string
	keys    []string
	ttl     time.Duration
	server  *http.Server

	mu     sync.Mutex
	leases map[string]*peerLease
	stop   chan struct{}
}

type peerLease struct {
	slot    *localSlotLease
	holder  string
	pool    string
	expires time.Time
}

func newConcurrencyLeaseServer(m *Manager, cfg internalconfig.ConcurrencyCoordinatorServeConfig) *concurrencyLeaseServer {
	s := &concurrencyLeaseServer{
		manager: m,
		listen:  strings.TrimSpace(cfg.Listen),
		keys:    append([]string(nil), cfg.Keys...),
		ttl:     cfg.EffectiveLeaseTTL(),
		leases:  make(map[string]*peerLease),
		stop:    make(chan struct{}),
	}
	return s
}

// Handler returns the lease API. It is exported through the Manager for tests
// and for embedding behind another listener.
func (s *concurrencyLeaseServer) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc(coordinatorAcquirePath, s.authorized(s.handleAcquire))
	mux.HandleFunc(coordinatorReleasePath, s.authorized(s.handleRelease))
	mux.HandleFunc(coordinatorRenewPath, s.authorized(s.handleRenew))
	mux.HandleFunc(coordinatorStatusPath, s.authorized(s.handleStatus))
	return mux
}

func (s *concurrencyLeaseServer) start() error {
	listener, errListen := net.Listen("tcp", s.listen)
	if errListen != nil {
		return errListen
	}
	s.server = &http.Server{Handler: s.Handler(), ReadHeaderTimeout: 10 * time.Second}
	go func() {
		if errServe := s.server.Serve(listener); errServe != nil && !errors.Is(errServe, http.ErrServerClosed) {
			log.Errorf("concurrency queue: lease listener %s stopped: %v", s.listen, errServe)
		}
	}()
	go s.expireLoop()
	log.Infof("concurrency queue: serving shared slots to peers on %s", s.listen)
	return nil
}

func (s *concurrencyLeaseServer) close() {
	if s == nil {
		return
	}
	select {
	case <-s.stop:
	default:
		close(s.stop)
	}
	if s.server != nil {
		if errClose := s.server.Close(); errClose != nil {
			log.Debugf("concurrency queue: close lease listener: %v", errClose)
		}
	}
	s.mu.Lock()
	leases := s.leases
	s.leases = make(map[string]*peerLease)
	s.mu.Unlock()
	for _, lease := range leases {
		lease.slot.Release(slotOutcomeNeutral)
	}
}

func (s *concurrencyLeaseServer) authorized(next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		presented := strings.TrimSpace(strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer "))
		ok := false
		for _, key := range s.keys {
			key = strings.TrimSpace(key)
			if key != "" && subtle.ConstantTimeCompare([]byte(key), []byte(presented)) == 1 {
				ok = true
			}
		}
		if !ok {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		next(w, r)
	}
}

func decodeCoordinatorBody(r *http.Request, out any) error {
	raw, errRead := io.ReadAll(io.LimitReader(r.Body, coordinatorMaxBody))
	if errRead != nil {
		return errRead
	}
	return json.Unmarshal(raw, out)
}

func writeCoordinatorJSON(w http.ResponseWriter, value any) {
	raw, errEncode := json.Marshal(value)
	if errEncode != nil {
		http.Error(w, errEncode.Error(), http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	if _, errWrite := w.Write(raw); errWrite != nil {
		log.Debugf("concurrency queue: write coordinator response: %v", errWrite)
	}
}

func (s *concurrencyLeaseServer) handleAcquire(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	var req coordinatorAcquireRequest
	if errDecode := decodeCoordinatorBody(r, &req); errDecode != nil || strings.TrimSpace(req.Pool) == "" {
		http.Error(w, "invalid acquire request", http.StatusBadRequest)
		return
	}
	s.manager.mergePeerDevinFreezes(req.DevinFreezes)
	cfg, _ := s.manager.concurrency.settings()
	settings := cfg.PoolSettings(req.Provider)
	if !settings.Enabled {
		writeCoordinatorJSON(w, coordinatorAcquireResponse{Unlimited: true, DevinFreezes: s.manager.devinFreezesForPeer()})
		return
	}
	queue := s.manager.concurrency.queue
	slot, errAcquire := queue.acquire(r.Context(), req.Pool, req.Provider, req.Session, settings)
	if errAcquire != nil {
		return
	}
	if r.Context().Err() != nil {
		slot.Release(slotOutcomeNeutral)
		return
	}
	id := newLeaseID()
	s.mu.Lock()
	s.leases[id] = &peerLease{slot: slot, holder: req.Holder, pool: req.Pool, expires: queue.now().Add(s.ttl)}
	s.mu.Unlock()
	writeCoordinatorJSON(w, coordinatorAcquireResponse{Lease: id, Limit: queue.limitOf(req.Pool), DevinFreezes: s.manager.devinFreezesForPeer()})
}

func (s *concurrencyLeaseServer) handleRelease(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	var req coordinatorReleaseRequest
	if errDecode := decodeCoordinatorBody(r, &req); errDecode != nil {
		http.Error(w, "invalid release request", http.StatusBadRequest)
		return
	}
	s.mu.Lock()
	lease := s.leases[req.Lease]
	delete(s.leases, req.Lease)
	s.mu.Unlock()
	if lease != nil {
		lease.slot.Release(parseSlotOutcome(req.Outcome))
	}
	writeCoordinatorJSON(w, struct {
		Released bool `json:"released"`
	}{Released: lease != nil})
}

func (s *concurrencyLeaseServer) handleRenew(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	var req coordinatorRenewRequest
	if errDecode := decodeCoordinatorBody(r, &req); errDecode != nil {
		http.Error(w, "invalid renew request", http.StatusBadRequest)
		return
	}
	s.manager.mergePeerDevinFreezes(req.DevinFreezes)
	expires := s.manager.concurrency.queue.now().Add(s.ttl)
	var resp coordinatorRenewResponse
	s.mu.Lock()
	for _, id := range req.Leases {
		if lease, ok := s.leases[id]; ok {
			lease.expires = expires
		} else {
			resp.Unknown = append(resp.Unknown, id)
		}
	}
	s.mu.Unlock()
	resp.DevinFreezes = s.manager.devinFreezesForPeer()
	writeCoordinatorJSON(w, resp)
}

func (s *concurrencyLeaseServer) handleStatus(w http.ResponseWriter, _ *http.Request) {
	writeCoordinatorJSON(w, s.manager.ConcurrencyStatus())
}

func (s *concurrencyLeaseServer) expireLoop() {
	ticker := time.NewTicker(max(s.ttl/4, time.Second))
	defer ticker.Stop()
	for {
		select {
		case <-s.stop:
			return
		case <-ticker.C:
			s.expireNow()
		}
	}
}

// expireNow frees leases whose holder stopped renewing them.
func (s *concurrencyLeaseServer) expireNow() int {
	now := s.manager.concurrency.queue.now()
	var expired []*peerLease
	s.mu.Lock()
	for id, lease := range s.leases {
		if now.After(lease.expires) {
			expired = append(expired, lease)
			delete(s.leases, id)
		}
	}
	s.mu.Unlock()
	for _, lease := range expired {
		log.Warnf("concurrency queue: lease of %s on %s expired without renewal; slot freed", lease.holder, lease.pool)
		lease.slot.Release(slotOutcomeNeutral)
	}
	return len(expired)
}

func (s *concurrencyLeaseServer) leaseCount() int {
	if s == nil {
		return 0
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.leases)
}

func newLeaseID() string {
	var raw [16]byte
	if _, errRand := rand.Read(raw[:]); errRand != nil {
		return fmt.Sprintf("lease-%d", time.Now().UnixNano())
	}
	return hex.EncodeToString(raw[:])
}

// applyConcurrencyServe starts, restarts or stops the peer lease listener.
func (m *Manager) applyConcurrencyServe(cfg internalconfig.ConcurrencyCoordinatorServeConfig) {
	current := m.concurrencyServer.Load()
	listen := strings.TrimSpace(cfg.Listen)
	if current != nil && current.listen == listen && slicesEqualStrings(current.keys, cfg.Keys) && current.ttl == cfg.EffectiveLeaseTTL() {
		return
	}
	if current != nil {
		current.close()
		m.concurrencyServer.Store(nil)
	}
	if listen == "" {
		return
	}
	if len(cfg.Keys) == 0 {
		log.Errorf("concurrency queue: serve.listen %s needs at least one serve.keys entry; not serving peers", listen)
		return
	}
	server := newConcurrencyLeaseServer(m, cfg)
	if errStart := server.start(); errStart != nil {
		log.Errorf("concurrency queue: listen for peers on %s: %v", listen, errStart)
		return
	}
	m.concurrencyServer.Store(server)
}

// ConcurrencyLeaseHandler exposes the peer lease API of this manager with the
// given keys, without opening a listener.
func (m *Manager) ConcurrencyLeaseHandler(keys []string) http.Handler {
	server := newConcurrencyLeaseServer(m, internalconfig.ConcurrencyCoordinatorServeConfig{Keys: keys})
	m.concurrencyServer.Store(server)
	return server.Handler()
}

func slicesEqualStrings(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	for index := range a {
		if a[index] != b[index] {
			return false
		}
	}
	return true
}
