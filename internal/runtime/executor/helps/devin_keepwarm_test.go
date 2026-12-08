package helps

import (
	"context"
	"errors"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/MoeForge/moego/ojson"
	cliproxyexecutor "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/executor"
)

func requireKeepWarm(t *testing.T, gate *devinFreeGate, key, wantReason string) *DevinFreeTicket {
	t.Helper()
	ticket, reason := gate.admitKeepWarm(key)
	if reason != wantReason {
		t.Fatalf("keep-warm reason = %q, want %q", reason, wantReason)
	}
	if (ticket != nil) != (wantReason == "") {
		t.Fatalf("keep-warm ticket = %v with reason %q", ticket, reason)
	}
	return ticket
}

func TestDevinKeepWarm_IdleUserAdmitted(t *testing.T) {
	clock := newFakeGateClock()
	gate := newDevinFreeGate(clock.Now, clock.At)
	requireKeepWarm(t, gate, "user-a", "").Finish(nil)
}

func TestDevinKeepWarm_DeferredWhileForegroundInFlight(t *testing.T) {
	clock := newFakeGateClock()
	gate := newDevinFreeGate(clock.Now, clock.At)
	fg := mustAdmit(t, startAcquire(context.Background(), gate, "user-a"))
	requireKeepWarm(t, gate, "user-a", DevinKeepWarmForegroundBusy)
	// Another user is not affected.
	requireKeepWarm(t, gate, "user-b", "").Finish(nil)
	fg.Finish(nil)
	requireKeepWarm(t, gate, "user-a", "").Finish(nil)
}

func TestDevinKeepWarm_ForegroundFinishedTwiceCountsOnce(t *testing.T) {
	clock := newFakeGateClock()
	gate := newDevinFreeGate(clock.Now, clock.At)
	a := mustAdmit(t, startAcquire(context.Background(), gate, "user-a"))
	b := mustAdmit(t, startAcquire(context.Background(), gate, "user-a"))
	a.Finish(nil)
	a.Finish(nil)
	requireKeepWarm(t, gate, "user-a", DevinKeepWarmForegroundBusy)
	b.Finish(nil)
	requireKeepWarm(t, gate, "user-a", "").Finish(nil)
}

func TestDevinKeepWarm_DeferredWhileGateHoldsOrRamps(t *testing.T) {
	clock := newFakeGateClock()
	gate := newDevinFreeGate(clock.Now, clock.At)
	first := mustAdmit(t, startAcquire(context.Background(), gate, "user-a"))
	first.Finish(testFreeLimitErr{msg: testFreeLimitMessage})
	requireKeepWarm(t, gate, "user-a", DevinKeepWarmGateHolding)

	// After the reset the gate is probing: still latched.
	clock.advance(3 * time.Minute)
	requireKeepWarm(t, gate, "user-a", DevinKeepWarmGateHolding)

	probe := mustAdmit(t, startAcquire(context.Background(), gate, "user-a"))
	probe.Accepted()
	probe.Finish(nil)
	requireKeepWarm(t, gate, "user-a", DevinKeepWarmGateRamping)

	clock.advance(devinFreeFragile)
	requireKeepWarm(t, gate, "user-a", "").Finish(nil)
}

func TestDevinKeepWarm_RefusedRefreshFreezesTheUser(t *testing.T) {
	clock := newFakeGateClock()
	gate := newDevinFreeGate(clock.Now, clock.At)
	refresh := requireKeepWarm(t, gate, "user-a", "")
	refresh.Finish(testFreeLimitErr{msg: testFreeLimitMessage})
	held := startAcquire(context.Background(), gate, "user-a")
	waitHeld(t, gate, "user-a", 1)
	mustStillHeld(t, held)
	clock.advance(3 * time.Minute)
	mustAdmit(t, held).Finish(nil)
}

func TestDevinKeepWarm_FiveMinuteBudgetCountsForegroundAndRefreshes(t *testing.T) {
	clock := newFakeGateClock()
	gate := newDevinFreeGate(clock.Now, clock.At)
	for i := 0; i < devinKeepWarmBudget5m/2; i++ {
		mustAdmit(t, startAcquire(context.Background(), gate, "user-a")).Finish(nil)
	}
	for i := 0; i < devinKeepWarmBudget5m-devinKeepWarmBudget5m/2; i++ {
		requireKeepWarm(t, gate, "user-a", "").Finish(nil)
	}
	requireKeepWarm(t, gate, "user-a", DevinKeepWarmBudget5m)
	// Foreground calls are never refused by the budget.
	mustAdmit(t, startAcquire(context.Background(), gate, "user-a")).Finish(nil)

	clock.advance(5*time.Minute + time.Second)
	requireKeepWarm(t, gate, "user-a", "").Finish(nil)
}

func TestDevinKeepWarm_HourBudget(t *testing.T) {
	clock := newFakeGateClock()
	gate := newDevinFreeGate(clock.Now, clock.At)
	// Spread so the 5 min window stays under its budget.
	for i := 0; i < devinKeepWarmBudget1h; i++ {
		mustAdmit(t, startAcquire(context.Background(), gate, "user-a")).Finish(nil)
		clock.advance(12 * time.Second)
	}
	requireKeepWarm(t, gate, "user-a", DevinKeepWarmBudget1h)
	clock.advance(15 * time.Minute)
	requireKeepWarm(t, gate, "user-a", "").Finish(nil)
}

func TestDevinKeepWarm_AdmissionMemoryIsBounded(t *testing.T) {
	clock := newFakeGateClock()
	gate := newDevinFreeGate(clock.Now, clock.At)
	for i := 0; i < 5*devinKeepWarmBudget1h; i++ {
		mustAdmit(t, startAcquire(context.Background(), gate, "user-a")).Finish(nil)
	}
	gate.mu.Lock()
	n := len(gate.users["user-a"].admitted)
	gate.mu.Unlock()
	if n > devinKeepWarmBudget1h {
		t.Fatalf("admissions kept = %d, want at most %d", n, devinKeepWarmBudget1h)
	}
}

func TestIsDevinKeepWarmRequest(t *testing.T) {
	for value, want := range map[string]bool{"keep-warm": true, " Keep-Warm ": true, "foreground": false, "": false} {
		h := http.Header{}
		if value != "" {
			h.Set("X-Droid-Request-Class", value)
		}
		if got := IsDevinKeepWarmRequest(h); got != want {
			t.Fatalf("IsDevinKeepWarmRequest(%q) = %t, want %t", value, got, want)
		}
	}
	if IsDevinKeepWarmRequest(nil) {
		t.Fatal("nil headers must not be keep-warm")
	}
}

func TestDevinKeepWarmDeferralResponse(t *testing.T) {
	err := DevinKeepWarmDeferral(DevinKeepWarmBudget5m)
	var terminated *cliproxyexecutor.RequestTerminatedError
	if !errors.As(err, &terminated) {
		t.Fatalf("deferral = %T, want *RequestTerminatedError", err)
	}
	if terminated.StatusCode() != http.StatusTooManyRequests {
		t.Fatalf("status = %d, want 429", terminated.StatusCode())
	}
	headers := terminated.ResponseHeaders()
	if got := headers.Get("X-Droid-Request-Deferred"); got != "keep-warm" {
		t.Fatalf("X-Droid-Request-Deferred = %q, want keep-warm", got)
	}
	if headers.Get("Retry-After") != "" {
		t.Fatal("deferral must not carry Retry-After")
	}
	body := ojson.NewDoc(terminated.ResponseBody())
	if got := body.Get("error.code").String(); got != "keep_warm_deferred" {
		t.Fatalf("error.code = %q, want keep_warm_deferred; body %s", got, terminated.ResponseBody())
	}
	if got := body.Get("error.type").String(); got != "rate_limit_error" {
		t.Fatalf("error.type = %q, want rate_limit_error", got)
	}
	if got := body.Get("type").String(); got != "error" {
		t.Fatalf("type = %q, want error", got)
	}
	if got := body.Get("error.message").String(); !strings.HasSuffix(got, ": budget-5m") {
		t.Fatalf("error.message = %q, want the reason", got)
	}
}
