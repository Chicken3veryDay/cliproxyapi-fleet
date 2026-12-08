package helps

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	cliproxyauth "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/auth"
)

const testFreeLimitMessage = "devin upstream error (resource_exhausted): Reached free model rate limit. Upgrade to Max for higher limits, or switch to a different model. Your limit will reset in 2 minutes (at 23:59 UTC)."

type testFreeLimitErr struct{ msg string }

func (e testFreeLimitErr) Error() string   { return e.msg }
func (e testFreeLimitErr) StatusCode() int { return 429 }

// fakeGateClock is a manual clock: timers fire only when advance passes them.
type fakeGateClock struct {
	mu     sync.Mutex
	now    time.Time
	timers []fakeGateTimer
}

type fakeGateTimer struct {
	at time.Time
	ch chan time.Time
}

func newFakeGateClock() *fakeGateClock {
	return &fakeGateClock{now: time.Date(2026, 12, 6, 20, 0, 0, 0, time.UTC)}
}

func (c *fakeGateClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *fakeGateClock) At(at time.Time) <-chan time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	ch := make(chan time.Time, 1)
	if !at.After(c.now) {
		ch <- c.now
		return ch
	}
	c.timers = append(c.timers, fakeGateTimer{at: at, ch: ch})
	return ch
}

func (c *fakeGateClock) advance(d time.Duration) {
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

type acquireResult struct {
	ticket *DevinFreeTicket
	err    error
}

func startAcquire(ctx context.Context, gate *devinFreeGate, key string) <-chan acquireResult {
	done := make(chan acquireResult, 1)
	go func() {
		ticket, err := gate.acquire(ctx, key)
		done <- acquireResult{ticket: ticket, err: err}
	}()
	return done
}

// waitHeld blocks until n callers are held in the gate for key.
func waitHeld(t *testing.T, gate *devinFreeGate, key string, n int) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for gate.held(key) != n {
		if time.Now().After(deadline) {
			t.Fatalf("held = %d, want %d", gate.held(key), n)
		}
		time.Sleep(time.Millisecond)
	}
}

func mustAdmit(t *testing.T, done <-chan acquireResult) *DevinFreeTicket {
	t.Helper()
	select {
	case res := <-done:
		if res.err != nil {
			t.Fatalf("acquire error: %v", res.err)
		}
		return res.ticket
	case <-time.After(2 * time.Second):
		t.Fatal("acquire still held, want admitted")
		return nil
	}
}

func mustStillHeld(t *testing.T, done <-chan acquireResult) {
	t.Helper()
	select {
	case res := <-done:
		t.Fatalf("acquire returned (err=%v), want still held", res.err)
	default:
	}
}

func TestDevinFreeGate_NoRefusalAdmitsAtOnce(t *testing.T) {
	clock := newFakeGateClock()
	gate := newDevinFreeGate(clock.Now, clock.At)
	for i := 0; i < 3; i++ {
		ticket := mustAdmit(t, startAcquire(context.Background(), gate, "user-a"))
		ticket.Finish(nil)
	}
}

func TestDevinFreeGate_RefusalFreezesUntilResetThenOneProbe(t *testing.T) {
	clock := newFakeGateClock()
	gate := newDevinFreeGate(clock.Now, clock.At)
	first := mustAdmit(t, startAcquire(context.Background(), gate, "user-a"))
	// A call that passed selection before the refusal landed is still in flight.
	leaked := mustAdmit(t, startAcquire(context.Background(), gate, "user-a"))
	first.Finish(testFreeLimitErr{msg: testFreeLimitMessage})

	a := startAcquire(context.Background(), gate, "user-a")
	b := startAcquire(context.Background(), gate, "user-a")
	waitHeld(t, gate, "user-a", 2)
	leaked.Finish(testFreeLimitErr{msg: testFreeLimitMessage})

	// The stated reset is "2 minutes" rounded up to the next whole minute.
	clock.advance(2*time.Minute + 59*time.Second)
	mustStillHeld(t, a)
	mustStillHeld(t, b)
	clock.advance(time.Second)

	var probe *DevinFreeTicket
	var other <-chan acquireResult
	select {
	case res := <-a:
		probe, other = res.ticket, b
	case res := <-b:
		probe, other = res.ticket, a
	case <-time.After(2 * time.Second):
		t.Fatal("no probe admitted after the reset")
	}
	waitHeld(t, gate, "user-a", 1)
	// The probe is still waiting for its first frame: no second call goes out,
	// even after the probe interval.
	clock.advance(devinFreeProbeInterval)
	waitHeld(t, gate, "user-a", 1)
	mustStillHeld(t, other)

	// The probe's first upstream frame releases the gate into paced recovery.
	probe.Accepted()
	waitHeld(t, gate, "user-a", 1)
	clock.advance(devinFreePaceStart)
	second := mustAdmit(t, other)
	probe.Finish(nil)
	second.Finish(nil)
}

func TestDevinFreeGate_ProbeRefusedFreezesAgain(t *testing.T) {
	clock := newFakeGateClock()
	gate := newDevinFreeGate(clock.Now, clock.At)
	first := mustAdmit(t, startAcquire(context.Background(), gate, "user-a"))
	first.Finish(testFreeLimitErr{msg: testFreeLimitMessage})
	clock.advance(3 * time.Minute)

	probe := mustAdmit(t, startAcquire(context.Background(), gate, "user-a"))
	waiter := startAcquire(context.Background(), gate, "user-a")
	waitHeld(t, gate, "user-a", 1)
	probe.Finish(testFreeLimitErr{msg: testFreeLimitMessage})

	clock.advance(2 * time.Minute)
	waitHeld(t, gate, "user-a", 1)
	mustStillHeld(t, waiter)
	clock.advance(time.Minute)
	mustAdmit(t, waiter).Finish(nil)
}

func TestDevinFreeGate_ProbeWithoutVerdictAllowsNextProbe(t *testing.T) {
	clock := newFakeGateClock()
	gate := newDevinFreeGate(clock.Now, clock.At)
	first := mustAdmit(t, startAcquire(context.Background(), gate, "user-a"))
	first.Finish(testFreeLimitErr{msg: testFreeLimitMessage})
	clock.advance(3 * time.Minute)

	probe := mustAdmit(t, startAcquire(context.Background(), gate, "user-a"))
	waiter := startAcquire(context.Background(), gate, "user-a")
	waitHeld(t, gate, "user-a", 1)
	// A transport error says nothing about the window: the next probe goes
	// after the probe interval.
	probe.Finish(errors.New("connection reset by peer"))
	waitHeld(t, gate, "user-a", 1)
	clock.advance(devinFreeProbeInterval)
	mustAdmit(t, waiter).Finish(nil)
}

func TestDevinFreeGate_PacingShrinksAndEnds(t *testing.T) {
	clock := newFakeGateClock()
	gate := newDevinFreeGate(clock.Now, clock.At)
	first := mustAdmit(t, startAcquire(context.Background(), gate, "user-a"))
	first.Finish(testFreeLimitErr{msg: testFreeLimitMessage})
	clock.advance(3 * time.Minute)
	probe := mustAdmit(t, startAcquire(context.Background(), gate, "user-a"))
	probe.Accepted()
	probe.Finish(nil)

	// Halfway through the fragile period the spacing is half the start.
	clock.advance(devinFreeFragile / 2)
	mustAdmit(t, startAcquire(context.Background(), gate, "user-a")).Finish(nil)
	next := startAcquire(context.Background(), gate, "user-a")
	waitHeld(t, gate, "user-a", 1)
	clock.advance(devinFreePaceStart/2 - time.Second)
	mustStillHeld(t, next)
	clock.advance(time.Second)
	mustAdmit(t, next).Finish(nil)

	// After the fragile period calls go out together again.
	clock.advance(devinFreeFragile)
	for i := 0; i < 3; i++ {
		mustAdmit(t, startAcquire(context.Background(), gate, "user-a")).Finish(nil)
	}
}

func TestDevinFreeGate_UsersAreIndependent(t *testing.T) {
	clock := newFakeGateClock()
	gate := newDevinFreeGate(clock.Now, clock.At)
	first := mustAdmit(t, startAcquire(context.Background(), gate, "user-a"))
	first.Finish(testFreeLimitErr{msg: testFreeLimitMessage})
	mustAdmit(t, startAcquire(context.Background(), gate, "user-b")).Finish(nil)
}

func TestDevinFreeGate_HeldCallerLeavesOnCancel(t *testing.T) {
	clock := newFakeGateClock()
	gate := newDevinFreeGate(clock.Now, clock.At)
	first := mustAdmit(t, startAcquire(context.Background(), gate, "user-a"))
	first.Finish(testFreeLimitErr{msg: testFreeLimitMessage})
	ctx, cancel := context.WithCancel(context.Background())
	done := startAcquire(ctx, gate, "user-a")
	waitHeld(t, gate, "user-a", 1)
	cancel()
	select {
	case res := <-done:
		if !errors.Is(res.err, context.Canceled) {
			t.Fatalf("err = %v, want context.Canceled", res.err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("canceled caller still held")
	}
	waitHeld(t, gate, "user-a", 0)
}

func TestDevinFreeGate_OtherErrorsDoNotFreeze(t *testing.T) {
	clock := newFakeGateClock()
	gate := newDevinFreeGate(clock.Now, clock.At)
	first := mustAdmit(t, startAcquire(context.Background(), gate, "user-a"))
	first.Finish(testFreeLimitErr{msg: "devin upstream error (resource_exhausted): Your daily usage quota has been exhausted."})
	mustAdmit(t, startAcquire(context.Background(), gate, "user-a")).Finish(nil)
}

func TestDevinFreeGateKey(t *testing.T) {
	cases := []struct {
		name  string
		auth  *cliproxyauth.Auth
		model string
		want  string
	}{
		{name: "metered model is not gated", auth: &cliproxyauth.Auth{ID: "a"}, model: "claude-opus-5-5", want: ""},
		{name: "user_id attribute", auth: &cliproxyauth.Auth{ID: "a", Attributes: map[string]string{"user_id": "user-1"}}, model: "swe-2-1-high", want: "user-1"},
		{name: "user_id metadata", auth: &cliproxyauth.Auth{ID: "a", Metadata: map[string]any{"user_id": "user-2"}}, model: "SWE-2-flash", want: "user-2"},
		{name: "falls back to the login", auth: &cliproxyauth.Auth{ID: "a"}, model: "swe-2-1-high", want: "auth:a"},
		{name: "no auth", auth: nil, model: "swe-2-1-high", want: ""},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := devinFreeGateKey(tc.auth, tc.model); got != tc.want {
				t.Fatalf("devinFreeGateKey = %q, want %q", got, tc.want)
			}
		})
	}
}

// latchedProbe freezes user-a, waits out the reset and admits one probe.
func latchedProbe(t *testing.T, clock *fakeGateClock, gate *devinFreeGate) *DevinFreeTicket {
	t.Helper()
	first := mustAdmit(t, startAcquire(context.Background(), gate, "user-a"))
	first.Finish(testFreeLimitErr{msg: testFreeLimitMessage})
	clock.advance(3 * time.Minute)
	return mustAdmit(t, startAcquire(context.Background(), gate, "user-a"))
}

// An HTTP error body is not a Connect frame: reading it must not release a
// latched user, whatever its first byte.
func TestDevinFreeGate_HTTPErrorBodyDoesNotReleaseProbe(t *testing.T) {
	for _, tc := range []struct {
		status int
		body   string
	}{
		{http.StatusServiceUnavailable, "Service Unavailable"},
		{http.StatusBadGateway, "<html>bad gateway</html>"},
		{http.StatusTooManyRequests, "Too Many Requests"},
	} {
		t.Run(http.StatusText(tc.status), func(t *testing.T) {
			clock := newFakeGateClock()
			gate := newDevinFreeGate(clock.Now, clock.At)
			probe := latchedProbe(t, clock, gate)
			resp := &http.Response{StatusCode: tc.status, Body: io.NopCloser(strings.NewReader(tc.body))}
			probe.WatchResponse(resp)
			if _, err := io.ReadAll(resp.Body); err != nil {
				t.Fatal(err)
			}
			probe.Finish(errors.New("upstream returned " + http.StatusText(tc.status)))

			gate.mu.Lock()
			latched := !gate.users["user-a"].frozenUntil.IsZero()
			gate.mu.Unlock()
			if !latched {
				t.Fatal("HTTP error body released the latched user")
			}
		})
	}
}

func TestDevinFreeGate_ConnectDataFrameReleasesProbe(t *testing.T) {
	clock := newFakeGateClock()
	gate := newDevinFreeGate(clock.Now, clock.At)
	probe := latchedProbe(t, clock, gate)
	resp := &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(bytes.NewReader(WrapConnectEnvelope([]byte("x"))))}
	probe.WatchResponse(resp)
	if _, err := io.ReadAll(resp.Body); err != nil {
		t.Fatal(err)
	}
	gate.mu.Lock()
	latched := !gate.users["user-a"].frozenUntil.IsZero()
	gate.mu.Unlock()
	if latched {
		t.Fatal("first Connect data frame did not release the user")
	}
	probe.Finish(nil)
}

// A probe accepted in an earlier latch must not free the probe slot of a
// later latch when it finally ends.
func TestDevinFreeGate_StaleProbeFinishKeepsCurrentProbeSlot(t *testing.T) {
	clock := newFakeGateClock()
	gate := newDevinFreeGate(clock.Now, clock.At)
	p1 := latchedProbe(t, clock, gate)
	p1.Accepted() // P1 keeps streaming.
	clock.advance(devinFreePaceStart)

	refused := mustAdmit(t, startAcquire(context.Background(), gate, "user-a"))
	refused.Finish(testFreeLimitErr{msg: testFreeLimitMessage})
	clock.advance(3 * time.Minute)
	p2 := mustAdmit(t, startAcquire(context.Background(), gate, "user-a"))
	waiter := startAcquire(context.Background(), gate, "user-a")
	waitHeld(t, gate, "user-a", 1)

	clock.advance(devinFreeProbeInterval + time.Second)
	p1.Finish(nil)
	select {
	case <-waiter:
		t.Fatal("a stale probe's end admitted a second probe while the current one is out")
	case <-time.After(200 * time.Millisecond):
	}
	p2.Finish(nil)
	clock.advance(devinFreeProbeInterval)
	mustAdmit(t, waiter).Finish(nil)
}

// Keep-warm needs each user's admissions for an hour; after that a quiet
// user's state goes when the next new user arrives.
func TestDevinFreeGate_IdleUsersAreNotKept(t *testing.T) {
	clock := newFakeGateClock()
	gate := newDevinFreeGate(clock.Now, clock.At)
	for i := 0; i < 5; i++ {
		mustAdmit(t, startAcquire(context.Background(), gate, "user-"+strconv.Itoa(i))).Finish(nil)
	}
	probe := latchedProbe(t, clock, gate)
	probe.Accepted()
	probe.Finish(nil)
	clock.advance(time.Hour)
	mustAdmit(t, startAcquire(context.Background(), gate, "user-new")).Finish(nil)
	gate.mu.Lock()
	n := len(gate.users)
	gate.mu.Unlock()
	if n != 1 {
		t.Fatalf("users kept = %d, want 1 (only the new one)", n)
	}
}
