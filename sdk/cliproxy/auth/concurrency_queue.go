package auth

import (
	"context"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/MoeForge/moego/json"
	internalconfig "github.com/router-for-me/CLIProxyAPI/v8/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/misc"
	log "github.com/sirupsen/logrus"
)

// slotOutcome tells the queue how an upstream call that held a slot ended.
type slotOutcome int

const (
	// slotOutcomeNeutral says nothing about upstream capacity (other errors, cancellation).
	slotOutcomeNeutral slotOutcome = iota
	// slotOutcomeSuccess counts toward probing the limit upward.
	slotOutcomeSuccess
	// slotOutcomePressure means upstream refused the call for concurrency.
	slotOutcomePressure
)

func (o slotOutcome) String() string {
	switch o {
	case slotOutcomeSuccess:
		return "success"
	case slotOutcomePressure:
		return "pressure"
	default:
		return "neutral"
	}
}

func parseSlotOutcome(value string) slotOutcome {
	switch strings.ToLower(strings.TrimSpace(value)) {
	case "success":
		return slotOutcomeSuccess
	case "pressure":
		return slotOutcomePressure
	default:
		return slotOutcomeNeutral
	}
}

// slotRelease ends one held slot exactly once.
type slotRelease interface {
	Release(outcome slotOutcome)
}

// concurrencyQueue keeps at most limit calls in flight per upstream pool and
// hands freed slots to waiting calls round-robin across sessions, FIFO within
// a session. The limit adapts: upstream concurrency refusals lower it to below
// the in-flight count that was refused, and a run of successes at full load
// raises it by one once the probe backoff after the last decrease has passed.
type concurrencyQueue struct {
	mu    sync.Mutex
	pools map[string]*concurrencyPool

	now   func() time.Time
	after func(time.Duration) <-chan time.Time

	probeBackoff    time.Duration
	maxProbeBackoff time.Duration

	statePath string
	learned   map[string]learnedConcurrencyLimit
	persistMu sync.Mutex
	persistWG sync.WaitGroup
}

type learnedConcurrencyLimit struct {
	Limit     int       `json:"limit"`
	UpdatedAt time.Time `json:"updated_at"`
}

type concurrencyStateFile struct {
	Version int                                `json:"version"`
	Pools   map[string]learnedConcurrencyLimit `json:"pools"`
}

type concurrencyPool struct {
	key      string
	provider string
	settings internalconfig.ConcurrencyPoolSettings

	limit    int
	inFlight int
	waiting  int

	successStreak     int
	probeBackoff      time.Duration
	probeBlockedUntil time.Time
	lastDecrease      time.Time
	lastChange        time.Time

	queues map[string][]*slotWaiter
	ring   []string
	next   int

	granted   uint64
	pressure  uint64
	successes uint64
}

type slotWaiter struct {
	session string
	ready   chan struct{}
	granted bool
	lease   *localSlotLease
}

type localSlotLease struct {
	queue *concurrencyQueue
	pool  *concurrencyPool
	once  sync.Once
}

// ConcurrencyPoolStatus is a point-in-time view of one pool.
type ConcurrencyPoolStatus struct {
	Pool              string    `json:"pool"`
	Provider          string    `json:"provider"`
	Limit             int       `json:"limit"`
	MinLimit          int       `json:"min_limit"`
	MaxLimit          int       `json:"max_limit"`
	InFlight          int       `json:"in_flight"`
	Queued            int       `json:"queued"`
	QueuedSessions    int       `json:"queued_sessions"`
	Granted           uint64    `json:"granted"`
	Successes         uint64    `json:"successes"`
	PressureEvents    uint64    `json:"pressure_events"`
	ProbeBlockedUntil time.Time `json:"probe_blocked_until,omitzero"`
	LastChange        time.Time `json:"last_change,omitzero"`
}

func newConcurrencyQueue() *concurrencyQueue {
	return &concurrencyQueue{
		pools:           make(map[string]*concurrencyPool),
		now:             time.Now,
		after:           time.After,
		probeBackoff:    30 * time.Second,
		maxProbeBackoff: 10 * time.Minute,
		learned:         make(map[string]learnedConcurrencyLimit),
	}
}

// configure applies global settings and reloads learned limits when the state
// file changes. Existing pools keep their learned limit, clamped to new bounds.
func (q *concurrencyQueue) configure(cfg internalconfig.ConcurrencyQueueConfig, statePath string) {
	q.mu.Lock()
	q.probeBackoff = cfg.EffectiveProbeBackoff()
	q.maxProbeBackoff = cfg.EffectiveMaxProbeBackoff()
	reload := statePath != q.statePath
	q.statePath = statePath
	for _, pool := range q.pools {
		pool.settings = cfg.PoolSettings(pool.provider)
		pool.limit = min(max(pool.limit, pool.settings.MinLimit), pool.settings.MaxLimit)
		q.dispatchLocked(pool)
	}
	q.mu.Unlock()
	if reload {
		q.loadState()
	}
}

func (q *concurrencyQueue) loadState() {
	q.mu.Lock()
	path := q.statePath
	q.mu.Unlock()
	if path == "" {
		return
	}
	raw, errRead := os.ReadFile(path)
	if errRead != nil {
		if !os.IsNotExist(errRead) {
			log.Warnf("concurrency queue: read learned limits %s: %v", path, errRead)
		}
		return
	}
	var state concurrencyStateFile
	if errDecode := json.Unmarshal(raw, &state); errDecode != nil {
		log.Warnf("concurrency queue: ignore unreadable learned limits %s: %v", path, errDecode)
		return
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	for key, entry := range state.Pools {
		if entry.Limit <= 0 {
			continue
		}
		q.learned[key] = entry
		if pool, ok := q.pools[key]; ok {
			pool.limit = min(max(entry.Limit, pool.settings.MinLimit), pool.settings.MaxLimit)
			q.dispatchLocked(pool)
		}
	}
	if len(state.Pools) > 0 {
		log.Infof("concurrency queue: loaded %d learned limits from %s", len(state.Pools), path)
	}
}

func (q *concurrencyQueue) poolLocked(key, provider string, settings internalconfig.ConcurrencyPoolSettings) *concurrencyPool {
	pool, ok := q.pools[key]
	if ok {
		pool.settings = settings
		return pool
	}
	limit := settings.InitialLimit
	if learned, okLearned := q.learned[key]; okLearned {
		limit = learned.Limit
	}
	pool = &concurrencyPool{
		key:          key,
		provider:     provider,
		settings:     settings,
		limit:        min(max(limit, settings.MinLimit), settings.MaxLimit),
		probeBackoff: q.probeBackoff,
		queues:       make(map[string][]*slotWaiter),
	}
	q.pools[key] = pool
	return pool
}

// acquire blocks until a slot of pool key is free or ctx ends. A caller whose
// ctx ends while queued leaves the queue at once.
func (q *concurrencyQueue) acquire(ctx context.Context, key, provider, session string, settings internalconfig.ConcurrencyPoolSettings) (*localSlotLease, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if errCtx := ctx.Err(); errCtx != nil {
		return nil, errCtx
	}
	q.mu.Lock()
	pool := q.poolLocked(key, provider, settings)
	if pool.waiting == 0 && pool.inFlight < pool.limit {
		pool.inFlight++
		pool.granted++
		q.mu.Unlock()
		return &localSlotLease{queue: q, pool: pool}, nil
	}
	waiter := &slotWaiter{session: session, ready: make(chan struct{})}
	pool.enqueueLocked(waiter)
	q.mu.Unlock()

	select {
	case <-waiter.ready:
		return waiter.lease, nil
	case <-ctx.Done():
		q.mu.Lock()
		if waiter.granted {
			q.mu.Unlock()
			waiter.lease.Release(slotOutcomeNeutral)
			return nil, ctx.Err()
		}
		pool.removeLocked(waiter)
		q.mu.Unlock()
		return nil, ctx.Err()
	}
}

// Release frees the slot and feeds the outcome into the limit.
func (l *localSlotLease) Release(outcome slotOutcome) {
	if l == nil || l.queue == nil {
		return
	}
	l.once.Do(func() {
		l.queue.release(l.pool, outcome)
	})
}

func (q *concurrencyQueue) release(pool *concurrencyPool, outcome slotOutcome) {
	q.mu.Lock()
	inFlightBefore := pool.inFlight
	pool.inFlight--
	oldLimit := pool.limit
	changed := q.adaptLocked(pool, outcome, inFlightBefore)
	newLimit := pool.limit
	key, provider, queued := pool.key, pool.provider, pool.waiting
	q.dispatchLocked(pool)
	if changed {
		q.learned[key] = learnedConcurrencyLimit{Limit: newLimit, UpdatedAt: q.now()}
	}
	q.mu.Unlock()
	if changed {
		log.WithFields(log.Fields{
			"pool":      key,
			"provider":  provider,
			"old_limit": oldLimit,
			"new_limit": newLimit,
			"in_flight": inFlightBefore,
			"queued":    queued,
			"reason":    outcome.String(),
		}).Info("concurrency queue: limit changed")
		q.persistAsync()
	}
}

func (q *concurrencyQueue) adaptLocked(pool *concurrencyPool, outcome slotOutcome, inFlightBefore int) bool {
	now := q.now()
	switch outcome {
	case slotOutcomePressure:
		pool.pressure++
		pool.successStreak = 0
		// A refusal after the probe window reopened means a probe failed: back
		// off longer. Refusals inside the window belong to the same event.
		if !pool.lastDecrease.IsZero() && !now.Before(pool.probeBlockedUntil) {
			pool.probeBackoff = min(pool.probeBackoff*2, q.maxProbeBackoff)
		}
		if pool.probeBackoff <= 0 {
			pool.probeBackoff = q.probeBackoff
		}
		pool.lastDecrease = now
		pool.probeBlockedUntil = now.Add(pool.probeBackoff)
		target := max(min(pool.limit-1, inFlightBefore-1), pool.settings.MinLimit)
		if target < pool.limit {
			pool.limit = target
			pool.lastChange = now
			return true
		}
	case slotOutcomeSuccess:
		pool.successes++
		if pool.waiting == 0 && inFlightBefore < pool.limit {
			return false
		}
		pool.successStreak++
		if pool.successStreak < pool.limit || now.Before(pool.probeBlockedUntil) || pool.limit >= pool.settings.MaxLimit {
			return false
		}
		pool.successStreak = 0
		pool.limit++
		pool.lastChange = now
		pool.probeBackoff = max(pool.probeBackoff/2, q.probeBackoff)
		return true
	}
	return false
}

func (pool *concurrencyPool) enqueueLocked(waiter *slotWaiter) {
	queue, ok := pool.queues[waiter.session]
	if !ok || len(queue) == 0 {
		pool.ring = append(pool.ring, waiter.session)
	}
	pool.queues[waiter.session] = append(queue, waiter)
	pool.waiting++
}

func (pool *concurrencyPool) removeLocked(waiter *slotWaiter) {
	queue := pool.queues[waiter.session]
	for index, candidate := range queue {
		if candidate != waiter {
			continue
		}
		queue = append(queue[:index], queue[index+1:]...)
		pool.waiting--
		break
	}
	if len(queue) > 0 {
		pool.queues[waiter.session] = queue
		return
	}
	delete(pool.queues, waiter.session)
	pool.dropFromRingLocked(waiter.session)
}

func (pool *concurrencyPool) dropFromRingLocked(session string) {
	for index, candidate := range pool.ring {
		if candidate != session {
			continue
		}
		pool.ring = append(pool.ring[:index], pool.ring[index+1:]...)
		if index < pool.next {
			pool.next--
		}
		break
	}
	if pool.next >= len(pool.ring) {
		pool.next = 0
	}
}

func (q *concurrencyQueue) dispatchLocked(pool *concurrencyPool) {
	for pool.inFlight < pool.limit && pool.waiting > 0 && len(pool.ring) > 0 {
		if pool.next >= len(pool.ring) {
			pool.next = 0
		}
		session := pool.ring[pool.next]
		queue := pool.queues[session]
		waiter := queue[0]
		queue = queue[1:]
		pool.waiting--
		if len(queue) == 0 {
			delete(pool.queues, session)
			pool.ring = append(pool.ring[:pool.next], pool.ring[pool.next+1:]...)
		} else {
			pool.queues[session] = queue
			pool.next++
		}
		pool.inFlight++
		pool.granted++
		waiter.granted = true
		waiter.lease = &localSlotLease{queue: q, pool: pool}
		close(waiter.ready)
	}
}

// limitOf returns the current limit of a pool, or 0 when unknown.
func (q *concurrencyQueue) limitOf(key string) int {
	q.mu.Lock()
	defer q.mu.Unlock()
	if pool, ok := q.pools[key]; ok {
		return pool.limit
	}
	return 0
}

func (q *concurrencyQueue) atMinLimit(key string) bool {
	q.mu.Lock()
	defer q.mu.Unlock()
	pool, ok := q.pools[key]
	return ok && pool.limit <= pool.settings.MinLimit
}

func (q *concurrencyQueue) snapshot() []ConcurrencyPoolStatus {
	q.mu.Lock()
	defer q.mu.Unlock()
	out := make([]ConcurrencyPoolStatus, 0, len(q.pools))
	for _, pool := range q.pools {
		out = append(out, ConcurrencyPoolStatus{
			Pool:              pool.key,
			Provider:          pool.provider,
			Limit:             pool.limit,
			MinLimit:          pool.settings.MinLimit,
			MaxLimit:          pool.settings.MaxLimit,
			InFlight:          pool.inFlight,
			Queued:            pool.waiting,
			QueuedSessions:    len(pool.ring),
			Granted:           pool.granted,
			Successes:         pool.successes,
			PressureEvents:    pool.pressure,
			ProbeBlockedUntil: pool.probeBlockedUntil,
			LastChange:        pool.lastChange,
		})
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Pool < out[j].Pool })
	return out
}

func (q *concurrencyQueue) persistAsync() {
	q.persistWG.Add(1)
	go func() {
		defer q.persistWG.Done()
		q.persist()
	}()
}

// persist writes every learned limit atomically. Writers serialize on
// persistMu and snapshot after taking it, so the last write is the newest.
func (q *concurrencyQueue) persist() {
	q.persistMu.Lock()
	defer q.persistMu.Unlock()
	q.mu.Lock()
	path := q.statePath
	state := concurrencyStateFile{Version: 1, Pools: make(map[string]learnedConcurrencyLimit, len(q.learned))}
	for key, entry := range q.learned {
		state.Pools[key] = entry
	}
	q.mu.Unlock()
	if path == "" {
		return
	}
	raw, errEncode := json.MarshalIndent(state, "", "  ")
	if errEncode != nil {
		log.Warnf("concurrency queue: encode learned limits: %v", errEncode)
		return
	}
	if errDir := os.MkdirAll(filepath.Dir(path), 0o700); errDir != nil {
		log.Warnf("concurrency queue: create state dir for %s: %v", path, errDir)
		return
	}
	if errWrite := misc.WriteFileAtomic(path, raw, 0o600); errWrite != nil {
		log.Warnf("concurrency queue: write learned limits %s: %v", path, errWrite)
	}
}

// waitPersisted blocks until pending learned-limit writes finish.
func (q *concurrencyQueue) waitPersisted() {
	q.persistWG.Wait()
}

// sleep waits d on the queue clock or until ctx ends.
func (q *concurrencyQueue) sleep(ctx context.Context, d time.Duration) error {
	if d <= 0 {
		return ctx.Err()
	}
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-q.after(d):
		return nil
	}
}
