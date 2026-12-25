package auth

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	internalconfig "github.com/router-for-me/CLIProxyAPI/v8/internal/config"
	cliproxyexecutor "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/executor"
	log "github.com/sirupsen/logrus"
)

const (
	concurrencyRequeueBackoffMin = 250 * time.Millisecond
	concurrencyRequeueBackoffMax = 5 * time.Second
	concurrencyRequeueHintMax    = 30 * time.Second
	concurrencyStateFileName     = "concurrency-limits.json"
)

// concurrencyPressureMarkers are upstream messages that mean "too many calls
// in flight right now" rather than a quota or rate window. Found in fleet
// logs: the Gemini web bridge ("direct IP slot full: concurrent limit
// reached", "already running its maximum number of concurrent Gemini
// requests"). The bridge uses the same "slot full" wording and the
// ip_slot_full code for its per-minute and per-hour budgets ("slot full: rph
// limit reached"), so those words alone are not concurrency. Documented
// elsewhere: Anthropic "Number of concurrent connections has exceeded your
// rate limit", OpenAI "Too many concurrent requests".
var concurrencyPressureMarkers = []string{
	"concurrent limit",
	"concurrency limit",
	"too many concurrent",
	"maximum number of concurrent",
	"concurrent connections has exceeded",
	"concurrent requests limit",
	"max concurrency",
}

// isConcurrencyPressureError reports whether err is an upstream refusal for
// concurrency. Refusals that state a wait of UsageLimitCooldownThreshold or
// more are rate-limit windows and keep the existing fail-fast handling.
func isConcurrencyPressureError(err error) bool {
	if err == nil {
		return false
	}
	switch statusCodeFromError(err) {
	case 0, 429, 502, 503, 529:
	default:
		return false
	}
	if wait := retryAfterFromError(err); wait != nil && *wait >= UsageLimitCooldownThreshold {
		return false
	}
	message := strings.ToLower(err.Error())
	for _, marker := range concurrencyPressureMarkers {
		if strings.Contains(message, marker) {
			return true
		}
	}
	return false
}

func slotOutcomeForError(err error) slotOutcome {
	if err == nil {
		return slotOutcomeSuccess
	}
	if isConcurrencyPressureError(err) {
		return slotOutcomePressure
	}
	return slotOutcomeNeutral
}

// concurrencyController owns the local queue, its settings and the optional
// coordinator client used to share queues with a peer proxy.
type concurrencyController struct {
	queue *concurrencyQueue

	mu               sync.RWMutex
	cfg              internalconfig.ConcurrencyQueueConfig
	defaultStatePath string
	remote           *concurrencyCoordinatorClient
	// peer exchanges Devin free-model refusals over the coordinator link.
	peer devinFreezeExchange
}

func newConcurrencyController() *concurrencyController {
	return &concurrencyController{queue: newConcurrencyQueue()}
}

func (c *concurrencyController) apply(cfg internalconfig.ConcurrencyQueueConfig) {
	c.mu.Lock()
	c.cfg = cfg
	statePath := c.statePathLocked()
	c.remote = c.remote.reconfigure(cfg.Coordinator, c.queue)
	if c.remote != nil {
		c.remote.setExchange(c.peer)
	}
	c.mu.Unlock()
	c.queue.configure(cfg, statePath)
}

func (c *concurrencyController) setDefaultStatePath(path string) {
	c.mu.Lock()
	c.defaultStatePath = path
	cfg := c.cfg
	statePath := c.statePathLocked()
	c.mu.Unlock()
	c.queue.configure(cfg, statePath)
}

func (c *concurrencyController) statePathLocked() string {
	if path := strings.TrimSpace(c.cfg.StateFile); path != "" {
		return path
	}
	return c.defaultStatePath
}

func (c *concurrencyController) settings() (internalconfig.ConcurrencyQueueConfig, *concurrencyCoordinatorClient) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.cfg, c.remote
}

// concurrencySlot is one acquired slot together with its pool identity.
type concurrencySlot struct {
	release slotRelease
	pool    string
	remote  bool
}

func (s *concurrencySlot) Release(outcome slotOutcome) {
	if s != nil && s.release != nil {
		s.release.Release(outcome)
	}
}

func concurrencyPoolKey(provider string, auth *Auth, model string, settings internalconfig.ConcurrencyPoolSettings) string {
	key := strings.ToLower(strings.TrimSpace(provider)) + "|" + auth.ID
	if settings.SharedPool != "" {
		key = "shared|" + settings.SharedPool
	}
	if settings.PerModel {
		key += "|" + strings.TrimSpace(model)
	}
	return key
}

func concurrencySessionKey(opts cliproxyexecutor.Options) string {
	for _, key := range []string{cliproxyexecutor.CanonicalSessionIDMetadataKey, cliproxyexecutor.ExecutionSessionMetadataKey} {
		if value, ok := opts.Metadata[key].(string); ok && strings.TrimSpace(value) != "" {
			return strings.TrimSpace(value)
		}
	}
	return ""
}

// acquireConcurrencySlot returns nil, nil when the queue is off for provider.
func (m *Manager) acquireConcurrencySlot(ctx context.Context, provider string, auth *Auth, model string, opts cliproxyexecutor.Options) (*concurrencySlot, error) {
	if m == nil || m.concurrency == nil || auth == nil || m.HomeEnabled() {
		return nil, nil
	}
	cfg, remote := m.concurrency.settings()
	settings := cfg.PoolSettings(provider)
	if !settings.Enabled {
		return nil, nil
	}
	key := concurrencyPoolKey(provider, auth, model, settings)
	session := concurrencySessionKey(opts)
	if remote != nil && cfg.Coordinator.Coordinates(provider) {
		lease, errRemote := remote.acquire(ctx, key, provider, session)
		if errRemote == nil {
			return &concurrencySlot{release: lease, pool: key, remote: true}, nil
		}
		if ctx != nil && ctx.Err() != nil {
			return nil, ctx.Err()
		}
	}
	lease, errLocal := m.concurrency.queue.acquire(ctx, key, provider, session, settings)
	if errLocal != nil {
		return nil, errLocal
	}
	return &concurrencySlot{release: lease, pool: key}, nil
}

// concurrencyRequeue decides whether a refused call goes back into the queue
// and waits the re-queue delay. It returns false when the error must reach
// the caller.
func (m *Manager) concurrencyRequeue(ctx context.Context, slot *concurrencySlot, err error, started time.Time, attempt int) bool {
	if slot == nil || !isConcurrencyPressureError(err) || (ctx != nil && ctx.Err() != nil) {
		return false
	}
	cfg, _ := m.concurrency.settings()
	queue := m.concurrency.queue
	if queue.now().Sub(started) >= cfg.EffectiveMaxRequeueWait() {
		return false
	}
	slot.Release(slotOutcomePressure)
	delay := time.Duration(0)
	if slot.remote || queue.atMinLimit(slot.pool) {
		delay = min(concurrencyRequeueBackoffMin<<min(attempt, 5), concurrencyRequeueBackoffMax)
		if hint := retryAfterFromError(err); hint != nil && *hint > delay {
			delay = min(*hint, concurrencyRequeueHintMax)
		}
	}
	log.Infof("concurrency queue: upstream at capacity, request re-queued pool=%s attempt=%d delay=%s", slot.pool, attempt+1, delay)
	if ctx == nil {
		ctx = context.Background()
	}
	if queue.sleep(ctx, delay) != nil {
		return false
	}
	forgetUpstreamAnswer(ctx)
	return true
}

// restampAfterWait gives a request that held a place in the queue a new
// execution sequence as it leaves for upstream. With the one from before the
// wait, its answer would count as older than a quota reset that happened while
// it waited, and be dropped.
func (m *Manager) restampAfterWait(slot *concurrencySlot, executionSeq *uint64) {
	if slot != nil && executionSeq != nil {
		*executionSeq = m.nextExecutionSeq()
	}
}

// executeWithConcurrencySlot runs one upstream call inside a pool slot. A
// concurrency refusal is retried inside the proxy and never reaches the client
// unless the re-queue budget runs out. executionSeq is renewed on every
// dispatch, see restampAfterWait.
func (m *Manager) executeWithConcurrencySlot(ctx context.Context, executor ProviderExecutor, auth *Auth, provider string, req cliproxyexecutor.Request, opts cliproxyexecutor.Options, executionSeq *uint64) (cliproxyexecutor.Response, error) {
	if m == nil || m.concurrency == nil {
		return executor.Execute(ctx, auth, req, opts)
	}
	started := m.concurrency.queue.now()
	for attempt := 0; ; attempt++ {
		resp, requeued, errExec := m.executeAttemptInSlot(ctx, executor, auth, provider, req, opts, started, attempt, executionSeq)
		if !requeued {
			return resp, errExec
		}
	}
}

// executeAttemptInSlot runs one attempt of executeWithConcurrencySlot. The
// deferred release frees the slot when the executor panics (Gin recovers the
// panic and keeps serving, so a leaked slot would wedge the pool); after a
// normal release it is a no-op because Release takes effect once.
func (m *Manager) executeAttemptInSlot(ctx context.Context, executor ProviderExecutor, auth *Auth, provider string, req cliproxyexecutor.Request, opts cliproxyexecutor.Options, started time.Time, attempt int, executionSeq *uint64) (cliproxyexecutor.Response, bool, error) {
	slot, errSlot := m.acquireConcurrencySlot(ctx, provider, auth, req.Model, opts)
	if errSlot != nil {
		return cliproxyexecutor.Response{}, false, errSlot
	}
	defer slot.Release(slotOutcomeNeutral)
	m.restampAfterWait(slot, executionSeq)
	resp, errExec := executor.Execute(ctx, auth, req, opts)
	if m.concurrencyRequeue(ctx, slot, errExec, started, attempt) {
		return cliproxyexecutor.Response{}, true, nil
	}
	slot.Release(slotOutcomeForError(errExec))
	return resp, false, errExec
}

// executeStreamWithConcurrencySlot runs one streaming upstream call inside a
// pool slot. The executor's stream is returned untouched; the slot is held
// until ctx ends, which the conductor guarantees when the stream finishes or
// is abandoned (the attempt context is canceled in both cases). A refusal
// returned by ExecuteStream is re-queued here; one carried in the first chunk
// is re-queued by requeueStreamBootstrap after the conductor reads it.
// executionSeq is renewed on every dispatch, see restampAfterWait.
func (m *Manager) executeStreamWithConcurrencySlot(ctx context.Context, executor ProviderExecutor, auth *Auth, provider string, req cliproxyexecutor.Request, opts cliproxyexecutor.Options, executionSeq *uint64) (*cliproxyexecutor.StreamResult, error) {
	if m == nil || m.concurrency == nil {
		return executor.ExecuteStream(ctx, auth, req, opts)
	}
	started, attempt := streamRequeueBudget(ctx, m.concurrency.queue.now())
	for ; ; attempt++ {
		result, requeued, errStream := m.executeStreamAttemptInSlot(ctx, executor, auth, provider, req, opts, started, attempt, executionSeq)
		if !requeued {
			return result, errStream
		}
	}
}

// executeStreamAttemptInSlot runs one attempt of
// executeStreamWithConcurrencySlot. Until the slot is handed to the returned
// stream, the deferred release frees it on every exit, a panic included.
func (m *Manager) executeStreamAttemptInSlot(ctx context.Context, executor ProviderExecutor, auth *Auth, provider string, req cliproxyexecutor.Request, opts cliproxyexecutor.Options, started time.Time, attempt int, executionSeq *uint64) (*cliproxyexecutor.StreamResult, bool, error) {
	slot, errSlot := m.acquireConcurrencySlot(ctx, provider, auth, req.Model, opts)
	if errSlot != nil {
		return nil, false, errSlot
	}
	handedToStream := false
	defer func() {
		if !handedToStream {
			slot.Release(slotOutcomeNeutral)
		}
	}()
	m.restampAfterWait(slot, executionSeq)
	result, errStream := executor.ExecuteStream(ctx, auth, req, opts)
	if slot == nil {
		return result, false, errStream
	}
	if errStream != nil {
		if m.concurrencyRequeue(ctx, slot, errStream, started, attempt) {
			discardStreamResult(result)
			return nil, true, nil
		}
		slot.Release(slotOutcomeForError(errStream))
		return result, false, errStream
	}
	m.holdSlotUntilDone(ctx, result, &streamSlotState{slot: slot, started: started, attempts: attempt})
	handedToStream = true
	return result, false, nil
}

func discardStreamResult(result *cliproxyexecutor.StreamResult) {
	if result != nil {
		discardStreamChunks(result.Chunks)
	}
}

// streamSlotState is the slot a returned stream holds, found again by its
// chunk channel when the first chunk turns out to be a refusal.
type streamSlotState struct {
	slot     *concurrencySlot
	started  time.Time
	attempts int
}

func (m *Manager) holdSlotUntilDone(ctx context.Context, result *cliproxyexecutor.StreamResult, state *streamSlotState) {
	var key <-chan cliproxyexecutor.StreamChunk
	if result != nil {
		key = result.Chunks
	}
	if key != nil {
		m.concurrencyStreams.Store(key, state)
	}
	if ctx == nil {
		ctx = context.Background()
	}
	go func() {
		<-ctx.Done()
		if key != nil {
			m.concurrencyStreams.CompareAndDelete(key, state)
		}
		state.slot.Release(slotOutcomeSuccess)
	}()
}

type streamRequeueBudgetKey struct{}

type streamRequeueBudgetValue struct {
	started  time.Time
	attempts int
}

// streamRequeueBudget keeps one re-queue budget across bootstrap retries.
func streamRequeueBudget(ctx context.Context, now time.Time) (time.Time, int) {
	if ctx != nil {
		if budget, ok := ctx.Value(streamRequeueBudgetKey{}).(streamRequeueBudgetValue); ok {
			return budget.started, budget.attempts
		}
	}
	return now, 0
}

// requeueStreamBootstrap handles a bootstrap error of a stream returned by
// executeStreamWithConcurrencySlot. For a concurrency refusal within budget it
// frees the slot as pressure, waits the re-queue delay and returns a context
// for the next attempt that keeps the original re-queue budget.
func (m *Manager) requeueStreamBootstrap(ctx context.Context, result *cliproxyexecutor.StreamResult, errBootstrap error) (context.Context, bool) {
	if m == nil || result == nil || result.Chunks == nil || errBootstrap == nil {
		return ctx, false
	}
	value, ok := m.concurrencyStreams.Load(result.Chunks)
	if !ok {
		return ctx, false
	}
	state := value.(*streamSlotState)
	if !isConcurrencyPressureError(errBootstrap) {
		state.slot.Release(slotOutcomeNeutral)
		return ctx, false
	}
	m.concurrencyStreams.CompareAndDelete(result.Chunks, state)
	if !m.concurrencyRequeue(ctx, state.slot, errBootstrap, state.started, state.attempts) {
		state.slot.Release(slotOutcomePressure)
		return ctx, false
	}
	return context.WithValue(ctx, streamRequeueBudgetKey{}, streamRequeueBudgetValue{started: state.started, attempts: state.attempts + 1}), true
}

// SetConcurrencyStateDir places the learned-limit state file in dir unless
// the config names one explicitly.
func (m *Manager) SetConcurrencyStateDir(dir string) {
	if m == nil || m.concurrency == nil {
		return
	}
	dir = strings.TrimSpace(dir)
	if dir == "" {
		return
	}
	if info, errStat := os.Stat(dir); errStat != nil || !info.IsDir() {
		return
	}
	m.concurrency.setDefaultStatePath(filepath.Join(dir, concurrencyStateFileName))
}

// SetConcurrencyClock replaces the queue clock (now and timer) so tests can
// control probe back-off and re-queue delays without wall-clock sleeps.
func (m *Manager) SetConcurrencyClock(now func() time.Time, after func(time.Duration) <-chan time.Time) {
	if m == nil || m.concurrency == nil || now == nil || after == nil {
		return
	}
	queue := m.concurrency.queue
	queue.mu.Lock()
	queue.now = now
	queue.after = after
	queue.mu.Unlock()
}

// ConcurrencyStatus is the observable state of the concurrency queue.
type ConcurrencyStatus struct {
	Enabled     bool                    `json:"enabled"`
	StateFile   string                  `json:"state_file,omitempty"`
	Coordinator *CoordinatorStatus      `json:"coordinator,omitempty"`
	Pools       []ConcurrencyPoolStatus `json:"pools"`
	Leases      int                     `json:"peer_leases,omitempty"`
}

// ConcurrencyStatus returns queue depth, in-flight and limit per pool.
func (m *Manager) ConcurrencyStatus() ConcurrencyStatus {
	if m == nil || m.concurrency == nil {
		return ConcurrencyStatus{Pools: []ConcurrencyPoolStatus{}}
	}
	cfg, remote := m.concurrency.settings()
	m.concurrency.queue.mu.Lock()
	statePath := m.concurrency.queue.statePath
	m.concurrency.queue.mu.Unlock()
	status := ConcurrencyStatus{
		Enabled:   cfg.QueueEnabled(),
		StateFile: statePath,
		Pools:     m.concurrency.queue.snapshot(),
	}
	if remote != nil {
		coordinator := remote.status()
		status.Coordinator = &coordinator
	}
	if server := m.concurrencyServer.Load(); server != nil {
		status.Leases = server.leaseCount()
	}
	return status
}
