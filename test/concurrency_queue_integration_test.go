package test

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/registry"
	runtimeexecutor "github.com/router-for-me/CLIProxyAPI/v8/internal/runtime/executor"
	_ "github.com/router-for-me/CLIProxyAPI/v8/internal/translator"
	"github.com/router-for-me/CLIProxyAPI/v8/sdk/api/handlers"
	openaihandlers "github.com/router-for-me/CLIProxyAPI/v8/sdk/api/handlers/openai"
	coreauth "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/auth"
	sdkconfig "github.com/router-for-me/CLIProxyAPI/v8/sdk/config"
)

// slotLimitedUpstream admits at most limit concurrent calls and answers the
// rest with the Gemini web bridge's real 429 "ip_slot_full" refusal.
type slotLimitedUpstream struct {
	mu        sync.Mutex
	limit     int
	active    int
	maxActive int
	seen      int
	refused   int
	work      time.Duration
}

func (u *slotLimitedUpstream) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	_, _ = io.Copy(io.Discard, r.Body)
	u.mu.Lock()
	u.seen++
	if u.active >= u.limit {
		u.refused++
		u.mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusTooManyRequests)
		_, _ = io.WriteString(w, `{"error":{"code":"ip_slot_full","message":"direct IP slot full: concurrent limit reached (configure proxies to scale)","type":"rate_limit_error"}}`)
		return
	}
	u.active++
	u.maxActive = max(u.maxActive, u.active)
	u.mu.Unlock()
	time.Sleep(u.work)
	// The slot frees before the response is written so a client that reuses
	// the slot right after reading the answer never races this decrement.
	u.mu.Lock()
	u.active--
	u.mu.Unlock()
	w.Header().Set("Content-Type", "application/json")
	_, _ = io.WriteString(w, `{"id":"c1","object":"chat.completion","created":1,"model":"slot-model","choices":[{"index":0,"message":{"role":"assistant","content":"ok"},"finish_reason":"stop"}],"usage":{"prompt_tokens":1,"completion_tokens":1,"total_tokens":2}}`)
}

func (u *slotLimitedUpstream) setLimit(limit int) {
	u.mu.Lock()
	u.limit = limit
	u.mu.Unlock()
}

type upstreamCounts struct{ seen, refused, maxActive int }

func (u *slotLimitedUpstream) takeCounts() upstreamCounts {
	u.mu.Lock()
	defer u.mu.Unlock()
	counts := upstreamCounts{seen: u.seen, refused: u.refused, maxActive: u.maxActive}
	u.seen, u.refused, u.maxActive = 0, 0, 0
	return counts
}

// manualClock moves only when advanced; timers run at 1/100 of their
// duration so re-queue back-offs stay short without freezing the test.
type manualClock struct {
	mu  sync.Mutex
	now time.Time
}

func (c *manualClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *manualClock) After(d time.Duration) <-chan time.Time {
	return time.After(d / 100)
}

func (c *manualClock) Advance(d time.Duration) {
	c.mu.Lock()
	c.now = c.now.Add(d)
	c.mu.Unlock()
}

const slotModel = "slot-model"

func newSlotProxy(t *testing.T, upstreamURL string, cfg *config.Config, clock *manualClock) (*coreauth.Manager, *gin.Engine) {
	t.Helper()
	manager := coreauth.NewManager(nil, &coreauth.RoundRobinSelector{}, nil)
	manager.SetRetryConfig(0, 0, 0)
	manager.SetConfig(cfg)
	manager.SetConcurrencyClock(clock.Now, clock.After)
	manager.RegisterExecutor(runtimeexecutor.NewOpenAICompatExecutor("slotcompat", cfg))
	auth := &coreauth.Auth{
		ID:         "slotcompat-shared",
		Provider:   "slotcompat",
		Status:     coreauth.StatusActive,
		Attributes: map[string]string{"base_url": upstreamURL + "/v1", "api_key": "k"},
	}
	if _, errRegister := manager.Register(context.Background(), auth); errRegister != nil {
		t.Fatalf("Register() error = %v", errRegister)
	}
	registry.GetGlobalRegistry().RegisterClient(auth.ID, auth.Provider, []*registry.ModelInfo{{ID: slotModel}})
	t.Cleanup(func() {
		registry.GetGlobalRegistry().UnregisterClient(auth.ID)
		manager.SetConfig(&config.Config{})
	})
	router := gin.New()
	router.POST("/v1/chat/completions", openaihandlers.NewOpenAIAPIHandler(handlers.NewBaseAPIHandlers(&sdkconfig.SDKConfig{}, manager)).ChatCompletions)
	return manager, router
}

// burst sends clients x perClient requests through router and returns the
// non-200 answers.
func burst(router http.Handler, clients, perClient int) []string {
	var mu sync.Mutex
	var failures []string
	var wg sync.WaitGroup
	for client := range clients {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range perClient {
				body := fmt.Sprintf(`{"model":%q,"messages":[{"role":"user","content":"hi from %d"}]}`, slotModel, client)
				req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(body))
				req.Header.Set("Content-Type", "application/json")
				rec := httptest.NewRecorder()
				router.ServeHTTP(rec, req)
				if rec.Code != http.StatusOK {
					mu.Lock()
					failures = append(failures, fmt.Sprintf("%d %s", rec.Code, rec.Body.String()))
					mu.Unlock()
				}
			}
		}()
	}
	wg.Wait()
	return failures
}

func slotPool(t *testing.T, manager *coreauth.Manager) coreauth.ConcurrencyPoolStatus {
	t.Helper()
	for _, pool := range manager.ConcurrencyStatus().Pools {
		if pool.Provider == "slotcompat" {
			return pool
		}
	}
	t.Fatalf("no slotcompat pool in %+v", manager.ConcurrencyStatus())
	return coreauth.ConcurrencyPoolStatus{}
}

func TestConcurrencyQueueTracksChangingUpstreamLimit(t *testing.T) {
	gin.SetMode(gin.TestMode)
	upstream := &slotLimitedUpstream{limit: 3, work: 15 * time.Millisecond}
	server := httptest.NewServer(upstream)
	defer server.Close()
	clock := &manualClock{now: time.Date(2026, 12, 6, 12, 0, 0, 0, time.UTC)}
	manager, router := newSlotProxy(t, server.URL, &config.Config{}, clock)

	const clients, perClient = 12, 6
	runPhase := func(name string, limit int) {
		t.Helper()
		if failures := burst(router, clients, perClient); len(failures) > 0 {
			t.Fatalf("%s: %d of %d client requests failed, first: %s", name, len(failures), clients*perClient, failures[0])
		}
		learning := upstream.takeCounts()
		pool := slotPool(t, manager)
		if pool.Limit != limit {
			t.Fatalf("%s: learned limit = %d, want %d (pool %+v)", name, pool.Limit, limit, pool)
		}
		if failures := burst(router, clients, perClient); len(failures) > 0 {
			t.Fatalf("%s settled: %d client requests failed, first: %s", name, len(failures), failures[0])
		}
		settled := upstream.takeCounts()
		if settled.refused != 0 || settled.maxActive > limit {
			t.Fatalf("%s settled: upstream refused %d calls, max in flight %d, want 0 refusals and <= %d", name, settled.refused, settled.maxActive, limit)
		}
		t.Logf("%s: N=%d clients=%d requests=%d learning: upstream attempts=%d excess(refused)=%d | settled: attempts=%d refused=%d max_in_flight=%d learned_limit=%d",
			name, limit, clients, clients*perClient, learning.seen, learning.refused, settled.seen, settled.refused, settled.maxActive, pool.Limit)
	}

	runPhase("phase 1 (N=3)", 3)

	upstream.setLimit(1)
	runPhase("phase 2 (N=1)", 1)

	// Capacity grows: once the probe back-off has passed, successes at full
	// load raise the limit until a probe above 5 is refused.
	upstream.setLimit(5)
	clock.Advance(time.Minute)
	before := slotPool(t, manager).PressureEvents
	var growth upstreamCounts
	for round := 0; ; round++ {
		if round == 20 {
			t.Fatalf("phase 3: limit never settled at 5: %+v", slotPool(t, manager))
		}
		if failures := burst(router, clients, perClient); len(failures) > 0 {
			t.Fatalf("phase 3 growth: %d client requests failed, first: %s", len(failures), failures[0])
		}
		counts := upstream.takeCounts()
		growth.seen += counts.seen
		growth.refused += counts.refused
		if pool := slotPool(t, manager); pool.Limit == 5 && pool.PressureEvents > before {
			break
		}
	}
	t.Logf("phase 3 (N=5) growth: upstream attempts=%d excess(refused probes)=%d", growth.seen, growth.refused)
	runPhase("phase 3 (N=5)", 5)
}

func TestConcurrencyQueueSharesOneQueueAcrossProxies(t *testing.T) {
	gin.SetMode(gin.TestMode)
	upstream := &slotLimitedUpstream{limit: 2, work: 15 * time.Millisecond}
	server := httptest.NewServer(upstream)
	defer server.Close()
	clock := &manualClock{now: time.Date(2026, 12, 6, 12, 0, 0, 0, time.UTC)}

	coordinator, coordinatorRouter := newSlotProxy(t, server.URL, &config.Config{}, clock)
	leaseServer := httptest.NewServer(coordinator.ConcurrencyLeaseHandler([]string{"peer-key"}))
	defer leaseServer.Close()
	peerCfg := &config.Config{ConcurrencyQueue: config.ConcurrencyQueueConfig{
		Coordinator: config.ConcurrencyCoordinatorClientConfig{URL: leaseServer.URL, Key: "peer-key", Holder: "rog-strix"},
	}}
	peer, peerRouter := newSlotProxy(t, server.URL, peerCfg, clock)

	both := func() []string {
		var wg sync.WaitGroup
		var mu sync.Mutex
		var failures []string
		for _, router := range []http.Handler{coordinatorRouter, peerRouter} {
			wg.Add(1)
			go func() {
				defer wg.Done()
				failed := burst(router, 6, 6)
				mu.Lock()
				failures = append(failures, failed...)
				mu.Unlock()
			}()
		}
		wg.Wait()
		return failures
	}

	if failures := both(); len(failures) > 0 {
		t.Fatalf("learning: %d client requests failed, first: %s", len(failures), failures[0])
	}
	learning := upstream.takeCounts()
	if failures := both(); len(failures) > 0 {
		t.Fatalf("settled: %d client requests failed, first: %s", len(failures), failures[0])
	}
	settled := upstream.takeCounts()
	if settled.refused != 0 || settled.maxActive > 2 {
		t.Fatalf("settled: the two proxies still competed upstream: refused=%d max_in_flight=%d", settled.refused, settled.maxActive)
	}
	if pool := slotPool(t, coordinator); pool.Limit != 2 {
		t.Fatalf("coordinator limit = %d, want 2", pool.Limit)
	}
	status := peer.ConcurrencyStatus()
	if status.Coordinator == nil || !status.Coordinator.Up || status.Coordinator.Fallbacks != 0 || len(status.Pools) != 0 {
		t.Fatalf("peer did not take every slot from the coordinator: %+v", status)
	}
	t.Logf("two proxies, N=2: learning attempts=%d excess=%d | settled attempts=%d refused=%d max_in_flight=%d",
		learning.seen, learning.refused, settled.seen, settled.refused, settled.maxActive)

	// The coordinator goes away (desktop off): the peer keeps serving from
	// its own queue.
	leaseServer.Close()
	if failures := burst(peerRouter, 6, 4); len(failures) > 0 {
		t.Fatalf("peer failed without its coordinator: %d failures, first: %s", len(failures), failures[0])
	}
	status = peer.ConcurrencyStatus()
	if status.Coordinator == nil || status.Coordinator.Up || status.Coordinator.Fallbacks == 0 || len(status.Pools) != 1 {
		t.Fatalf("peer did not fall back to its local queue: %+v", status)
	}
}
