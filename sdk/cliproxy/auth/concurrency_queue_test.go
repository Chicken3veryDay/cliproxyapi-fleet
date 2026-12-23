package auth

import (
	"context"
	"errors"
	"net/http/httptest"
	"path/filepath"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	internalconfig "github.com/router-for-me/CLIProxyAPI/v8/internal/config"
	cliproxyexecutor "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/executor"
)

// fakeQueueClock is a manual clock: now only moves on advance, and timers
// fire when the clock passes their deadline.
type fakeQueueClock struct {
	mu     sync.Mutex
	now    time.Time
	timers []fakeQueueTimer
}

type fakeQueueTimer struct {
	at time.Time
	ch chan time.Time
}

func newFakeQueueClock() *fakeQueueClock {
	return &fakeQueueClock{now: time.Date(2026, 12, 6, 12, 0, 0, 0, time.UTC)}
}

func (c *fakeQueueClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *fakeQueueClock) After(d time.Duration) <-chan time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	ch := make(chan time.Time, 1)
	if d <= 0 {
		ch <- c.now
		return ch
	}
	c.timers = append(c.timers, fakeQueueTimer{at: c.now.Add(d), ch: ch})
	return ch
}

func (c *fakeQueueClock) Advance(d time.Duration) {
	c.mu.Lock()
	c.now = c.now.Add(d)
	kept := c.timers[:0]
	for _, timer := range c.timers {
		if !timer.at.After(c.now) {
			timer.ch <- c.now
			continue
		}
		kept = append(kept, timer)
	}
	c.timers = kept
	c.mu.Unlock()
}

func (c *fakeQueueClock) pendingTimers() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.timers)
}

func newTestConcurrencyQueue(clock *fakeQueueClock) *concurrencyQueue {
	q := newConcurrencyQueue()
	q.now = clock.Now
	q.after = clock.After
	return q
}

func testPoolSettings(initial int) internalconfig.ConcurrencyPoolSettings {
	return internalconfig.ConcurrencyPoolSettings{Enabled: true, InitialLimit: initial, MinLimit: 1, MaxLimit: 64}
}

// waitUntil yields until cond holds; the deadline only guards a hung test.
func waitQueueUntil(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		runtime.Gosched()
	}
}

func poolStatus(q *concurrencyQueue, key string) ConcurrencyPoolStatus {
	for _, status := range q.snapshot() {
		if status.Pool == key {
			return status
		}
	}
	return ConcurrencyPoolStatus{}
}

func acquireAsync(q *concurrencyQueue, ctx context.Context, key, session string, settings internalconfig.ConcurrencyPoolSettings) <-chan *localSlotLease {
	out := make(chan *localSlotLease, 1)
	go func() {
		lease, errAcquire := q.acquire(ctx, key, "test", session, settings)
		if errAcquire != nil {
			close(out)
			return
		}
		out <- lease
	}()
	return out
}

func TestConcurrencyQueueEnforcesLimit(t *testing.T) {
	q := newTestConcurrencyQueue(newFakeQueueClock())
	settings := testPoolSettings(2)
	first, _ := q.acquire(context.Background(), "p", "test", "s1", settings)
	second, _ := q.acquire(context.Background(), "p", "test", "s2", settings)
	third := acquireAsync(q, context.Background(), "p", "s3", settings)
	waitQueueUntil(t, "third call queued", func() bool { return poolStatus(q, "p").Queued == 1 })
	if status := poolStatus(q, "p"); status.InFlight != 2 {
		t.Fatalf("in flight = %d, want 2", status.InFlight)
	}
	select {
	case <-third:
		t.Fatal("third call got a slot while the pool was full")
	default:
	}
	first.Release(slotOutcomeNeutral)
	lease := <-third
	if lease == nil {
		t.Fatal("third call did not get the freed slot")
	}
	if status := poolStatus(q, "p"); status.InFlight != 2 || status.Queued != 0 {
		t.Fatalf("after hand-off in_flight=%d queued=%d, want 2/0", status.InFlight, status.Queued)
	}
	second.Release(slotOutcomeNeutral)
	lease.Release(slotOutcomeNeutral)
}

func TestConcurrencyQueueIsFairAcrossSessions(t *testing.T) {
	q := newTestConcurrencyQueue(newFakeQueueClock())
	settings := testPoolSettings(1)
	holder, _ := q.acquire(context.Background(), "p", "test", "holder", settings)

	type grant struct {
		name  string
		lease *localSlotLease
	}
	grants := make(chan grant, 8)
	enqueue := func(name, session string, queued int) {
		go func() {
			lease, errAcquire := q.acquire(context.Background(), "p", "test", session, settings)
			if errAcquire == nil {
				grants <- grant{name: name, lease: lease}
			}
		}()
		waitQueueUntil(t, name+" queued", func() bool { return poolStatus(q, "p").Queued == queued })
	}
	enqueue("A1", "A", 1)
	enqueue("A2", "A", 2)
	enqueue("A3", "A", 3)
	enqueue("B1", "B", 4)

	holder.Release(slotOutcomeNeutral)
	var order []string
	for range 4 {
		next := <-grants
		order = append(order, next.name)
		next.lease.Release(slotOutcomeNeutral)
	}
	want := []string{"A1", "B1", "A2", "A3"}
	for index := range want {
		if order[index] != want[index] {
			t.Fatalf("grant order = %v, want %v (session B must not wait behind A's burst)", order, want)
		}
	}
}

func TestConcurrencyQueueCancelWhileQueuedLeavesQueue(t *testing.T) {
	q := newTestConcurrencyQueue(newFakeQueueClock())
	settings := testPoolSettings(1)
	holder, _ := q.acquire(context.Background(), "p", "test", "holder", settings)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		_, errAcquire := q.acquire(ctx, "p", "test", "gone", settings)
		done <- errAcquire
	}()
	waitQueueUntil(t, "call queued", func() bool { return poolStatus(q, "p").Queued == 1 })
	cancel()
	if errAcquire := <-done; !errors.Is(errAcquire, context.Canceled) {
		t.Fatalf("acquire error = %v, want context.Canceled", errAcquire)
	}
	if status := poolStatus(q, "p"); status.Queued != 0 || status.QueuedSessions != 0 {
		t.Fatalf("queued=%d sessions=%d after cancel, want 0/0", status.Queued, status.QueuedSessions)
	}
	holder.Release(slotOutcomeNeutral)
	if status := poolStatus(q, "p"); status.InFlight != 0 {
		t.Fatalf("canceled waiter took the freed slot: in_flight=%d", status.InFlight)
	}
}

func TestConcurrencyQueueDecreasesOnPressure(t *testing.T) {
	q := newTestConcurrencyQueue(newFakeQueueClock())
	settings := testPoolSettings(16)
	var leases []*localSlotLease
	for range 3 {
		lease, _ := q.acquire(context.Background(), "p", "test", "", settings)
		leases = append(leases, lease)
	}
	// Three in flight and upstream refused one: upstream holds at most two.
	leases[0].Release(slotOutcomePressure)
	if got := q.limitOf("p"); got != 2 {
		t.Fatalf("limit after refusal at 3 in flight = %d, want 2", got)
	}
	leases[1].Release(slotOutcomePressure)
	if got := q.limitOf("p"); got != 1 {
		t.Fatalf("limit after second refusal = %d, want 1", got)
	}
	leases[2].Release(slotOutcomePressure)
	if got := q.limitOf("p"); got != 1 {
		t.Fatalf("limit went below min-limit: %d", got)
	}
}

func TestConcurrencyQueueProbesUpAfterSuccesses(t *testing.T) {
	clock := newFakeQueueClock()
	q := newTestConcurrencyQueue(clock)
	settings := testPoolSettings(2)
	// Learn a decrease so probing is blocked for the probe back-off.
	a, _ := q.acquire(context.Background(), "p", "test", "", settings)
	b, _ := q.acquire(context.Background(), "p", "test", "", settings)
	a.Release(slotOutcomePressure)
	b.Release(slotOutcomeNeutral)
	if got := q.limitOf("p"); got != 1 {
		t.Fatalf("limit = %d, want 1", got)
	}

	runSaturated := func(successes int) {
		for range successes {
			lease, _ := q.acquire(context.Background(), "p", "test", "", settings)
			waiter := acquireAsync(q, context.Background(), "p", "w", settings)
			if q.limitOf("p") == 1 {
				waitQueueUntil(t, "waiter queued", func() bool { return poolStatus(q, "p").Queued == 1 })
			}
			lease.Release(slotOutcomeSuccess)
			if next := <-waiter; next != nil {
				next.Release(slotOutcomeNeutral)
			}
		}
	}
	runSaturated(3)
	if got := q.limitOf("p"); got != 1 {
		t.Fatalf("limit probed up inside the back-off window: %d", got)
	}
	clock.Advance(31 * time.Second)
	runSaturated(1)
	if got := q.limitOf("p"); got != 2 {
		t.Fatalf("limit after a full window of successes = %d, want 2", got)
	}

	// Successes without load say nothing about higher capacity.
	for range 10 {
		lease, _ := q.acquire(context.Background(), "p", "test", "", settings)
		lease.Release(slotOutcomeSuccess)
	}
	if got := q.limitOf("p"); got != 2 {
		t.Fatalf("idle successes raised the limit to %d", got)
	}
}

func TestConcurrencyQueuePersistsLearnedLimits(t *testing.T) {
	path := filepath.Join(t.TempDir(), "concurrency-limits.json")
	clock := newFakeQueueClock()
	q := newTestConcurrencyQueue(clock)
	q.configure(internalconfig.ConcurrencyQueueConfig{}, path)
	settings := testPoolSettings(8)
	var leases []*localSlotLease
	for range 4 {
		lease, _ := q.acquire(context.Background(), "claude|a.json", "claude", "", settings)
		leases = append(leases, lease)
	}
	leases[0].Release(slotOutcomePressure)
	for _, lease := range leases[1:] {
		lease.Release(slotOutcomeNeutral)
	}
	q.waitPersisted()

	restarted := newTestConcurrencyQueue(clock)
	restarted.configure(internalconfig.ConcurrencyQueueConfig{}, path)
	lease, _ := restarted.acquire(context.Background(), "claude|a.json", "claude", "", settings)
	defer lease.Release(slotOutcomeNeutral)
	if got := restarted.limitOf("claude|a.json"); got != 3 {
		t.Fatalf("limit after restart = %d, want learned 3", got)
	}
}

// concurrencyTestError is an upstream error with a status and optional Retry-After.
type concurrencyTestError struct {
	status     int
	message    string
	retryAfter *time.Duration
}

func (e *concurrencyTestError) Error() string              { return e.message }
func (e *concurrencyTestError) StatusCode() int            { return e.status }
func (e *concurrencyTestError) RetryAfter() *time.Duration { return e.retryAfter }

func slotFullError() error {
	return &concurrencyTestError{status: 429, message: `{"error":{"code":"ip_slot_full","message":"direct IP slot full: concurrent limit reached (configure proxies to scale)"}}`}
}

func newConcurrencyTestManager(t *testing.T, executor *claudeCancellationTestExecutor, initialLimit int) (*Manager, *Auth, string, *fakeQueueClock) {
	t.Helper()
	manager, auth, model := newClaudeCancellationTestManager(t, executor, nil)
	manager.SetConfig(&internalconfig.Config{ConcurrencyQueue: internalconfig.ConcurrencyQueueConfig{InitialLimit: initialLimit}})
	clock := newFakeQueueClock()
	manager.SetConcurrencyClock(clock.Now, clock.After)
	return manager, auth, model, clock
}

func TestManagerRequeuesUpstreamConcurrencyRefusal(t *testing.T) {
	var calls atomic.Int32
	executor := &claudeCancellationTestExecutor{}
	executor.executeFn = func(context.Context, *Auth) (cliproxyexecutor.Response, error) {
		if calls.Add(1) == 1 {
			return cliproxyexecutor.Response{}, slotFullError()
		}
		return cliproxyexecutor.Response{Payload: []byte(`{"ok":true}`)}, nil
	}
	manager, auth, model, clock := newConcurrencyTestManager(t, executor, 1)

	done := make(chan error, 1)
	go func() {
		_, errExecute := manager.Execute(context.Background(), []string{"claude"}, cliproxyexecutor.Request{Model: model}, cliproxyexecutor.Options{})
		done <- errExecute
	}()
	// At min-limit the re-queue waits a short back-off on the queue clock.
	waitQueueUntil(t, "re-queue back-off timer", func() bool { return clock.pendingTimers() == 1 || calls.Load() >= 2 })
	clock.Advance(time.Second)
	if errExecute := <-done; errExecute != nil {
		t.Fatalf("client saw an error for an upstream concurrency refusal: %v", errExecute)
	}
	if got := calls.Load(); got != 2 {
		t.Fatalf("upstream calls = %d, want 2 (refused, then retried in the proxy)", got)
	}
	requireClaudeCancellationNeutral(t, manager, auth.ID, model)
	status := manager.ConcurrencyStatus()
	if len(status.Pools) != 1 || status.Pools[0].PressureEvents != 1 || status.Pools[0].InFlight != 0 {
		t.Fatalf("pool status = %+v, want one pressure event and nothing in flight", status.Pools)
	}
}

// A quota reset while a request waits for its next try must not make the answer
// to that try look older than the reset.
func TestManagerCountsQuotaFailureOfRequestThatWaitedThroughReset(t *testing.T) {
	quotaError := func() error {
		retry := time.Hour
		return &concurrencyTestError{status: 429, message: `{"error":{"type":"rate_limit_error","message":"usage limit reached"}}`, retryAfter: &retry}
	}
	firstChunk := func(err error) (*cliproxyexecutor.StreamResult, error) {
		chunks := make(chan cliproxyexecutor.StreamChunk, 1)
		chunks <- cliproxyexecutor.StreamChunk{Err: err}
		close(chunks)
		return &cliproxyexecutor.StreamResult{Chunks: chunks}, nil
	}
	for name, stream := range map[string]bool{"whole": false, "stream": true} {
		t.Run(name, func(t *testing.T) {
			withQuotaCooldownEnabled(t)
			var calls atomic.Int32
			answer := func() error {
				if calls.Add(1) == 1 {
					return slotFullError()
				}
				return quotaError()
			}
			executor := &claudeCancellationTestExecutor{}
			executor.executeFn = func(context.Context, *Auth) (cliproxyexecutor.Response, error) {
				return cliproxyexecutor.Response{}, answer()
			}
			executor.streamFn = func(context.Context, *Auth) (*cliproxyexecutor.StreamResult, error) {
				return firstChunk(answer())
			}
			manager, auth, model, clock := newConcurrencyTestManager(t, executor, 1)
			done := make(chan error, 1)
			go func() {
				var err error
				if stream {
					var result *cliproxyexecutor.StreamResult
					result, err = manager.ExecuteStream(context.Background(), []string{"claude"}, cliproxyexecutor.Request{Model: model}, cliproxyexecutor.Options{Stream: true})
					if err == nil {
						for chunk := range result.Chunks {
							err = chunk.Err
						}
					}
				} else {
					_, err = manager.Execute(context.Background(), []string{"claude"}, cliproxyexecutor.Request{Model: model}, cliproxyexecutor.Options{})
				}
				done <- err
			}()
			waitQueueUntil(t, "re-queue back-off timer", func() bool { return clock.pendingTimers() == 1 })
			if _, _, errReset := manager.ResetQuota(WithSkipPersist(context.Background()), auth.ID); errReset != nil {
				t.Fatalf("ResetQuota returned error: %v", errReset)
			}
			clock.Advance(time.Second)
			if err := <-done; err == nil {
				t.Fatal("the quota failure did not reach the client")
			}
			got, _ := manager.GetByID(auth.ID)
			if state := existingModelState(got, model); state == nil || !state.Unavailable {
				t.Fatalf("the quota failure after the reset was dropped as old: %+v", state)
			}
		})
	}
}

func TestManagerConcurrencyLongRateLimitStillFailsFast(t *testing.T) {
	wait := 7 * time.Minute
	cases := map[string]error{
		"devin free-model limit":   &concurrencyTestError{status: 429, message: "devin upstream error (resource_exhausted): Reached free model rate limit. Your limit will reset in 7 minutes (at 01:11 UTC).", retryAfter: &wait},
		"slot full with long wait": &concurrencyTestError{status: 429, message: "direct IP slot full: concurrent limit reached", retryAfter: &wait},
	}
	for name, upstreamErr := range cases {
		t.Run(name, func(t *testing.T) {
			var calls atomic.Int32
			executor := &claudeCancellationTestExecutor{}
			executor.executeFn = func(context.Context, *Auth) (cliproxyexecutor.Response, error) {
				calls.Add(1)
				return cliproxyexecutor.Response{}, upstreamErr
			}
			manager, _, model, _ := newConcurrencyTestManager(t, executor, 4)
			_, errExecute := manager.Execute(context.Background(), []string{"claude"}, cliproxyexecutor.Request{Model: model}, cliproxyexecutor.Options{})
			if errExecute == nil {
				t.Fatal("long rate-limit window did not reach the client")
			}
			if got := calls.Load(); got != 1 {
				t.Fatalf("upstream calls = %d, want 1 (no re-queue for a long window)", got)
			}
			if pools := manager.ConcurrencyStatus().Pools; len(pools) != 1 || pools[0].PressureEvents != 0 || pools[0].Limit != 4 {
				t.Fatalf("pool status = %+v, want the limit untouched", pools)
			}
		})
	}
}

func TestManagerStreamHoldsSlotUntilStreamEnds(t *testing.T) {
	release := make(chan struct{})
	var streams atomic.Int32
	executor := &claudeCancellationTestExecutor{}
	executor.streamFn = func(context.Context, *Auth) (*cliproxyexecutor.StreamResult, error) {
		chunks := make(chan cliproxyexecutor.StreamChunk, 1)
		chunks <- cliproxyexecutor.StreamChunk{Payload: []byte("first")}
		if streams.Add(1) == 1 {
			go func() {
				<-release
				close(chunks)
			}()
		} else {
			close(chunks)
		}
		return &cliproxyexecutor.StreamResult{Chunks: chunks}, nil
	}
	manager, _, model, _ := newConcurrencyTestManager(t, executor, 1)

	first, errFirst := manager.ExecuteStream(context.Background(), []string{"claude"}, cliproxyexecutor.Request{Model: model}, cliproxyexecutor.Options{Stream: true})
	if errFirst != nil {
		t.Fatalf("first stream error = %v", errFirst)
	}
	<-first.Chunks

	secondDone := make(chan error, 1)
	go func() {
		second, errSecond := manager.ExecuteStream(context.Background(), []string{"claude"}, cliproxyexecutor.Request{Model: model}, cliproxyexecutor.Options{Stream: true})
		if errSecond == nil {
			for range second.Chunks {
			}
		}
		secondDone <- errSecond
	}()
	waitQueueUntil(t, "second stream queued", func() bool {
		pools := manager.ConcurrencyStatus().Pools
		return len(pools) == 1 && pools[0].Queued == 1
	})
	if got := streams.Load(); got != 1 {
		t.Fatalf("second stream reached upstream while the first held the slot (%d calls)", got)
	}
	close(release)
	for range first.Chunks {
	}
	if errSecond := <-secondDone; errSecond != nil {
		t.Fatalf("second stream error = %v", errSecond)
	}
	if got := streams.Load(); got != 2 {
		t.Fatalf("upstream streams = %d, want 2", got)
	}
}

func TestManagerStreamRequeuesConcurrencyRefusalInFirstChunk(t *testing.T) {
	var streams atomic.Int32
	executor := &claudeCancellationTestExecutor{}
	executor.streamFn = func(context.Context, *Auth) (*cliproxyexecutor.StreamResult, error) {
		chunks := make(chan cliproxyexecutor.StreamChunk, 1)
		if streams.Add(1) == 1 {
			chunks <- cliproxyexecutor.StreamChunk{Err: slotFullError()}
		} else {
			chunks <- cliproxyexecutor.StreamChunk{Payload: []byte("ok")}
		}
		close(chunks)
		return &cliproxyexecutor.StreamResult{Chunks: chunks}, nil
	}
	manager, _, model, clock := newConcurrencyTestManager(t, executor, 4)
	type streamOutcome struct {
		result *cliproxyexecutor.StreamResult
		err    error
	}
	done := make(chan streamOutcome, 1)
	go func() {
		result, errStream := manager.ExecuteStream(context.Background(), []string{"claude"}, cliproxyexecutor.Request{Model: model}, cliproxyexecutor.Options{Stream: true})
		done <- streamOutcome{result: result, err: errStream}
	}()
	// A refusal with one call in flight drops the limit to min-limit, so the
	// re-queue waits its back-off on the queue clock.
	waitQueueUntil(t, "re-queue back-off timer", func() bool { return clock.pendingTimers() == 1 })
	clock.Advance(time.Second)
	outcome := <-done
	if outcome.err != nil {
		t.Fatalf("stream error = %v", outcome.err)
	}
	for chunk := range outcome.result.Chunks {
		if chunk.Err != nil {
			t.Fatalf("client saw the concurrency refusal: %v", chunk.Err)
		}
	}
	if got := streams.Load(); got != 2 {
		t.Fatalf("upstream streams = %d, want 2", got)
	}
}

func recoveredPanic(fn func()) (recovered any) {
	defer func() { recovered = recover() }()
	fn()
	return nil
}

// Gin recovers handler panics and keeps the process serving, so a slot held
// across a panicking executor must still be freed or a limit=1 pool wedges.
func TestManagerConcurrencyReleasesSlotOnExecutorPanic(t *testing.T) {
	const boom = "executor bug"
	for _, viaCoordinator := range []bool{false, true} {
		for _, stream := range []bool{false, true} {
			name := "execute"
			if stream {
				name = "stream"
			}
			if viaCoordinator {
				name += " via coordinator"
			}
			t.Run(name, func(t *testing.T) {
				var calls atomic.Int32
				executor := &claudeCancellationTestExecutor{}
				executor.executeFn = func(context.Context, *Auth) (cliproxyexecutor.Response, error) {
					if calls.Add(1) == 1 {
						panic(boom)
					}
					return cliproxyexecutor.Response{Payload: []byte(`{"ok":true}`)}, nil
				}
				executor.streamFn = func(context.Context, *Auth) (*cliproxyexecutor.StreamResult, error) {
					if calls.Add(1) == 1 {
						panic(boom)
					}
					chunks := make(chan cliproxyexecutor.StreamChunk, 1)
					chunks <- cliproxyexecutor.StreamChunk{Payload: []byte("ok")}
					close(chunks)
					return &cliproxyexecutor.StreamResult{Chunks: chunks}, nil
				}
				manager, _, model, _ := newConcurrencyTestManager(t, executor, 1)
				// slots is the manager whose queue enforces the limit.
				slots := manager
				if viaCoordinator {
					slots = NewManager(nil, nil, nil)
					slots.SetConfig(&internalconfig.Config{ConcurrencyQueue: internalconfig.ConcurrencyQueueConfig{InitialLimit: 1, MaxLimit: 1}})
					leaseServer := httptest.NewServer(slots.ConcurrencyLeaseHandler([]string{"peer-key"}))
					t.Cleanup(leaseServer.Close)
					manager.SetConfig(&internalconfig.Config{ConcurrencyQueue: internalconfig.ConcurrencyQueueConfig{
						InitialLimit: 1,
						Coordinator:  internalconfig.ConcurrencyCoordinatorClientConfig{URL: leaseServer.URL, Key: "peer-key", Holder: "peer"},
					}})
					t.Cleanup(func() { manager.SetConfig(&internalconfig.Config{}) })
				}

				call := func() error {
					if stream {
						result, errStream := manager.ExecuteStream(context.Background(), []string{"claude"}, cliproxyexecutor.Request{Model: model}, cliproxyexecutor.Options{Stream: true})
						if errStream == nil {
							for range result.Chunks {
							}
						}
						return errStream
					}
					_, errExecute := manager.Execute(context.Background(), []string{"claude"}, cliproxyexecutor.Request{Model: model}, cliproxyexecutor.Options{})
					return errExecute
				}

				if got := recoveredPanic(func() { _ = call() }); got != boom {
					t.Fatalf("recovered %v, want the executor panic %q to reach the caller", got, boom)
				}
				if viaCoordinator {
					if held := manager.ConcurrencyStatus().Coordinator.HeldLeases; held != 0 {
						t.Fatalf("peer still holds %d coordinator lease(s) after the panic", held)
					}
				}
				// Check before the next call: with a leaked slot it would queue forever.
				waitQueueUntil(t, "slot freed after the panic", func() bool {
					pools := slots.ConcurrencyStatus().Pools
					return len(pools) == 1 && pools[0].InFlight == 0
				})

				if errCall := call(); errCall != nil {
					t.Fatalf("call after the panic failed: %v", errCall)
				}
				if got := calls.Load(); got != 2 {
					t.Fatalf("upstream calls = %d, want 2", got)
				}
				waitQueueUntil(t, "slot freed after the second call", func() bool {
					pools := slots.ConcurrencyStatus().Pools
					return len(pools) == 1 && pools[0].InFlight == 0 && pools[0].Queued == 0
				})
			})
		}
	}
}

func TestIsConcurrencyPressureErrorClassifiesFleetMessages(t *testing.T) {
	long := 10 * time.Minute
	short := 20 * time.Second
	cases := []struct {
		err  error
		want bool
	}{
		{slotFullError(), true},
		{&concurrencyTestError{status: 502, message: "The proxy's direct outgoing IP is already running its maximum number of concurrent Gemini requests, so the request for gemini-4-neon was not sent", retryAfter: &short}, true},
		{&concurrencyTestError{status: 429, message: `{"type":"error","error":{"type":"rate_limit_error","message":"Number of concurrent connections has exceeded your rate limit."}}`}, true},
		{&concurrencyTestError{status: 429, message: "Too many concurrent requests for this model"}, true},
		{&concurrencyTestError{status: 429, message: "direct IP slot full: concurrent limit reached", retryAfter: &long}, false},
		{&concurrencyTestError{status: 429, message: `{"error":{"code":"ip_slot_full","message":"direct IP slot full: rph limit reached (configure proxies to scale)"}}`}, false},
		{&concurrencyTestError{status: 429, message: `{"error":{"code":"ip_slot_full","message":"all proxy slots full: rpm limit reached"}}`}, false},
		{&concurrencyTestError{status: 429, message: "The proxy's direct outgoing IP is out of its hourly request budget (which keeps Google from blocking the IP), so the request for gemini-4-neon was not sent. Retry in about 10 minutes."}, false},
		{&concurrencyTestError{status: 429, message: "devin upstream error (resource_exhausted): Reached free model rate limit."}, false},
		{&concurrencyTestError{status: 429, message: `{"type":"error","error":{"type":"rate_limit_error","message":"This request would exceed your account's rate limit. Please try again later."}}`}, false},
		{&concurrencyTestError{status: 429, message: "You have no credits remaining."}, false},
		{&concurrencyTestError{status: 400, message: "too many concurrent tool calls in request"}, false},
	}
	for _, tc := range cases {
		if got := isConcurrencyPressureError(tc.err); got != tc.want {
			t.Errorf("isConcurrencyPressureError(%q) = %v, want %v", tc.err.Error(), got, tc.want)
		}
	}
}

func TestConcurrencyPoolKeySharedPoolJoinsCredentials(t *testing.T) {
	cfg := internalconfig.ConcurrencyQueueConfig{Providers: map[string]internalconfig.ConcurrencyQueueProviderConfig{
		"openai-compatible-gemini-web": {SharedPool: "gemini-web-ip"},
		"devin":                        {SharedPool: "devin-user", PerModel: true},
	}}
	desktop := &Auth{ID: "openai-compatibility:gemini-web:aaaa"}
	rogStrix := &Auth{ID: "openai-compatibility:gemini-web:bbbb"}
	gemini := cfg.PoolSettings("openai-compatible-gemini-web")
	if a, b := concurrencyPoolKey("openai-compatible-gemini-web", desktop, "gemini-4-neon", gemini), concurrencyPoolKey("openai-compatible-gemini-web", rogStrix, "gemini-4-neon", gemini); a != b {
		t.Fatalf("shared pool keys differ: %q vs %q", a, b)
	}
	devin := cfg.PoolSettings("devin")
	orgA, orgB := &Auth{ID: "devin-user-1.json"}, &Auth{ID: "devin-user-1-org-2.json"}
	if a, b := concurrencyPoolKey("devin", orgA, "swe-2-1", devin), concurrencyPoolKey("devin", orgB, "swe-2-1", devin); a != b {
		t.Fatalf("one Devin user split into two pools: %q vs %q", a, b)
	}
	if a, b := concurrencyPoolKey("devin", orgA, "swe-2-1", devin), concurrencyPoolKey("devin", orgA, "swe-flash2", devin); a == b {
		t.Fatalf("per-model pools collapsed: %q", a)
	}
	plain := cfg.PoolSettings("claude")
	if a, b := concurrencyPoolKey("claude", orgA, "m", plain), concurrencyPoolKey("claude", orgB, "m", plain); a == b {
		t.Fatalf("credentials without shared-pool share a pool: %q", a)
	}
}
