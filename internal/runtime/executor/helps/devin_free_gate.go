package helps

import (
	"context"
	"io"
	"net/http"
	"strings"
	"sync"
	"time"

	cliproxyauth "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/auth"
	log "github.com/sirupsen/logrus"
)

// Recovery gate for Devin's free-model rate limit, ported from devin2api's
// rate gate (github.com/hoan9an/devin2api, internal/adapter/devin/rategate.go
// at 228c8b3, MIT; see its docs/upstream-rate-limit.md v3/v4).
//
// The free-model limiter counts refused attempts against the user's budget and
// lengthens the penalty on repeated violations, so the moment after a stated
// reset matters: releasing every waiting call at once refuses most of them and
// freezes the user again within a window or two. The conductor already cools
// every SWE model of the user until the reset; this gate sits right before the
// upstream send and shapes what goes out around it:
//
//   - frozen: until the stated reset, held calls wait (calls that passed
//     selection before the cooldown landed would otherwise leak a refusal);
//   - probing: after the reset, one call at a time goes out, a new one at most
//     every devinFreeProbeInterval, until an upstream data frame arrives;
//   - fragile: after that frame, calls are spaced devinFreePaceStart apart,
//     shrinking linearly to no spacing over devinFreeFragile.
//
// Outside these phases calls pass straight through. Held calls wait until they
// are admitted or their context ends, like the concurrency queue; the gate never
// returns an error of its own, so it never feeds the conductor's cooldown.
const (
	devinFreeProbeInterval = 8 * time.Second
	devinFreeFragile       = 10 * time.Minute
	devinFreePaceStart     = 15 * time.Second
	// devinFreeDefaultFreeze applies when a refusal carries no usable reset.
	devinFreeDefaultFreeze = time.Minute
	// devinFreeHoldLogMin keeps instant admissions out of the log.
	devinFreeHoldLogMin = time.Second
)

type devinFreeGate struct {
	now func() time.Time
	// at fires once the clock reaches the given instant.
	at func(time.Time) <-chan time.Time

	mu    sync.Mutex
	users map[string]*devinFreeUser
}

type devinFreeUser struct {
	// frozenUntil is the stated reset; non-zero means latched (frozen before it,
	// probing after it) until an upstream frame is accepted.
	frozenUntil time.Time
	// probe is the outstanding probe, nil when none is out.
	probe        *DevinFreeTicket
	nextProbe    time.Time
	fragileUntil time.Time
	nextPaced    time.Time
	held         int
	// inFlight counts admitted foreground calls that have not finished.
	inFlight int
	// admitted holds recent admission times (foreground and keep-warm) for
	// the keep-warm budget, oldest first, pruned to the last hour.
	admitted []time.Time
	// changed is closed and replaced on every state change to wake held calls.
	changed chan struct{}
}

var defaultDevinFreeGate = newDevinFreeGate(time.Now, func(t time.Time) <-chan time.Time { return time.After(time.Until(t)) })

func newDevinFreeGate(now func() time.Time, at func(time.Time) <-chan time.Time) *devinFreeGate {
	return &devinFreeGate{now: now, at: at, users: make(map[string]*devinFreeUser)}
}

// AcquireDevinFreeSlot waits until a call to chatModelUID on auth may go
// upstream. It returns a nil ticket (whose methods are no-ops) for models
// outside the free SWE family. The only error is the context's.
func AcquireDevinFreeSlot(ctx context.Context, auth *cliproxyauth.Auth, chatModelUID string) (*DevinFreeTicket, error) {
	key := devinFreeGateKey(auth, chatModelUID)
	if key == "" {
		return nil, nil
	}
	return defaultDevinFreeGate.acquire(ctx, key)
}

// devinFreeGateKey returns the Devin user whose free-model window covers the
// call, or "" when the model is not a free SWE model. Every login (org) of a
// user shares one window, so logins with the same user_id share one key.
func devinFreeGateKey(auth *cliproxyauth.Auth, chatModelUID string) string {
	if auth == nil || !strings.HasPrefix(strings.ToLower(strings.TrimSpace(chatModelUID)), "swe-") {
		return ""
	}
	if id := strings.TrimSpace(auth.Attributes["user_id"]); id != "" {
		return id
	}
	if id, ok := auth.Metadata["user_id"].(string); ok && strings.TrimSpace(id) != "" {
		return strings.TrimSpace(id)
	}
	return "auth:" + auth.ID
}

func (g *devinFreeGate) userLocked(key string) *devinFreeUser {
	u := g.users[key]
	if u == nil {
		// A new user is rare: sweep the others then, so users that went
		// quiet do not stay forever.
		now := g.now()
		for other, ou := range g.users {
			g.dropIfIdleLocked(other, ou, now)
		}
		u = &devinFreeUser{changed: make(chan struct{})}
		g.users[key] = u
	}
	return u
}

// dropIfIdleLocked forgets a user with nothing to remember: no held, in-flight
// or probing call, no latch or fragile period, and no admission in the last
// hour that keep-warm still counts.
func (g *devinFreeGate) dropIfIdleLocked(key string, u *devinFreeUser, now time.Time) {
	if u.held != 0 || u.inFlight != 0 || u.probe != nil || !u.frozenUntil.IsZero() || now.Before(u.fragileUntil) || g.users[key] != u {
		return
	}
	u.pruneAdmissionsLocked(now)
	if len(u.admitted) == 0 {
		delete(g.users, key)
	}
}

func (u *devinFreeUser) notifyLocked() {
	close(u.changed)
	u.changed = make(chan struct{})
}

func (g *devinFreeGate) acquire(ctx context.Context, key string) (*DevinFreeTicket, error) {
	entered := g.now()
	phase := ""
	counted := false
	g.mu.Lock()
	// The entry is needed even when nothing is shaped: keep-warm admission
	// reads the user's in-flight calls and recent admissions.
	u := g.userLocked(key)
	defer func() {
		if counted {
			u.held--
		}
		g.dropIfIdleLocked(key, u, g.now())
		g.mu.Unlock()
	}()
	for {
		now := g.now()
		var wake time.Time
		admit, probe := false, false
		switch {
		case !u.frozenUntil.IsZero() && now.Before(u.frozenUntil):
			phase, wake = "frozen", u.frozenUntil
		case !u.frozenUntil.IsZero():
			phase = "probing"
			switch {
			case u.probe != nil:
				// Woken by the outstanding probe's verdict.
			case now.Before(u.nextProbe):
				wake = u.nextProbe
			default:
				u.nextProbe = now.Add(devinFreeProbeInterval)
				admit, probe = true, true
			}
		case now.Before(u.fragileUntil):
			if now.Before(u.nextPaced) {
				phase, wake = "fragile", u.nextPaced
				break
			}
			left := float64(u.fragileUntil.Sub(now)) / float64(devinFreeFragile)
			u.nextPaced = now.Add(time.Duration(float64(devinFreePaceStart) * left))
			admit = true
		default:
			admit = true
		}
		if admit {
			if held := now.Sub(entered); held >= devinFreeHoldLogMin {
				log.Infof("devin free gate: admitted after %s held (%s) user=%s probe=%t", held.Round(time.Second), phase, key, probe)
			}
			ticket := &DevinFreeTicket{gate: g, key: key, foreground: true}
			if probe {
				u.probe = ticket
			}
			u.inFlight++
			u.recordAdmissionLocked(now)
			return ticket, nil
		}
		if !counted {
			counted = true
			u.held++
		}
		changed := u.changed
		var timer <-chan time.Time
		if !wake.IsZero() {
			timer = g.at(wake)
		}
		g.mu.Unlock()
		select {
		case <-ctx.Done():
			g.mu.Lock()
			return nil, ctx.Err()
		case <-changed:
		case <-timer:
		}
		g.mu.Lock()
	}
}

// held reports how many calls for key are waiting in the gate.
func (g *devinFreeGate) held(key string) int {
	g.mu.Lock()
	defer g.mu.Unlock()
	if u := g.users[key]; u != nil {
		return u.held
	}
	return 0
}

// DevinFreeTicket is one admitted upstream call. Accepted reports the first
// upstream data frame and Finish the call's end; both are safe on a nil ticket.
type DevinFreeTicket struct {
	gate       *devinFreeGate
	key        string
	foreground bool

	mu       sync.Mutex
	accepted bool
	finished bool
}

// Accepted records that upstream admitted the call (its first data frame
// arrived). A latched user is released into the fragile period.
func (t *DevinFreeTicket) Accepted() {
	if t == nil {
		return
	}
	t.mu.Lock()
	first := !t.accepted && !t.finished
	t.accepted = true
	t.mu.Unlock()
	if !first {
		return
	}
	g := t.gate
	g.mu.Lock()
	defer g.mu.Unlock()
	u := g.users[t.key]
	if u == nil {
		return
	}
	if u.probe == t {
		u.probe = nil
	}
	now := g.now()
	if u.frozenUntil.IsZero() {
		g.dropIfIdleLocked(t.key, u, now)
		return
	}
	u.frozenUntil = time.Time{}
	u.fragileUntil = now.Add(devinFreeFragile)
	u.nextPaced = now.Add(devinFreePaceStart)
	u.notifyLocked()
	log.Infof("devin free gate: released by an accepted call, pacing for %s user=%s", devinFreeFragile, t.key)
}

// Finish records the end of the call. A free-model rate-limit refusal freezes
// the user until its stated reset; any other outcome only frees the probe.
func (t *DevinFreeTicket) Finish(err error) {
	if t == nil {
		return
	}
	t.mu.Lock()
	if t.finished {
		t.mu.Unlock()
		return
	}
	t.finished = true
	t.mu.Unlock()
	g := t.gate
	g.mu.Lock()
	defer g.mu.Unlock()
	refused := err != nil && strings.Contains(strings.ToLower(err.Error()), "free model rate limit")
	u := g.users[t.key]
	if u == nil {
		if !refused {
			return
		}
		u = g.userLocked(t.key)
	}
	now := g.now()
	if t.foreground {
		u.inFlight--
	}
	changed := false
	if u.probe == t {
		u.probe = nil
		changed = true
	}
	if refused {
		until := now.Add(devinFreeDefaultFreeze)
		if reset := DevinRateLimitResetAfter(err.Error(), now); reset != nil {
			until = now.Add(*reset)
		}
		u.fragileUntil = now.Add(devinFreeFragile)
		probing := !u.frozenUntil.IsZero() && !now.Before(u.frozenUntil)
		if (probing && until.After(now)) || until.After(u.frozenUntil) {
			u.frozenUntil = until
			u.nextProbe = until
			changed = true
			log.Infof("devin free gate: free-model limit, holding calls until %s user=%s", until.UTC().Format(time.RFC3339), t.key)
		}
	}
	if changed {
		u.notifyLocked()
	}
	g.dropIfIdleLocked(t.key, u, now)
}

type devinFreeTicketKey struct{}

// WithDevinFreeTicket carries the ticket to the stream reader, which sees the
// refusal trailer.
func WithDevinFreeTicket(ctx context.Context, t *DevinFreeTicket) context.Context {
	if t == nil {
		return ctx
	}
	return context.WithValue(ctx, devinFreeTicketKey{}, t)
}

// DevinFreeTicketFrom returns the ticket carried by ctx, or nil.
func DevinFreeTicketFrom(ctx context.Context) *DevinFreeTicket {
	t, _ := ctx.Value(devinFreeTicketKey{}).(*DevinFreeTicket)
	return t
}

// WatchResponse marks the ticket accepted when a successful response body
// yields the start of a Connect frame that is not the end-of-stream trailer
// (Devin refuses with a lone trailer). Error bodies are not Connect frames and
// are never watched.
func (t *DevinFreeTicket) WatchResponse(resp *http.Response) {
	if t == nil || resp == nil || resp.Body == nil || resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return
	}
	resp.Body = &devinFreeWatchedBody{ReadCloser: resp.Body, ticket: t}
}

type devinFreeWatchedBody struct {
	io.ReadCloser
	ticket *DevinFreeTicket
	seen   bool
}

func (b *devinFreeWatchedBody) Read(p []byte) (int, error) {
	n, err := b.ReadCloser.Read(p)
	if n > 0 && !b.seen {
		b.seen = true
		if p[0]&ConnectFlagEndStream == 0 {
			b.ticket.Accepted()
		}
	}
	return n, err
}

func init() {
	cliproxyauth.SetDevinPeerFreezeHook(freezeDevinFreeGateFromPeer)
}

// freezeDevinFreeGateFromPeer holds this hub's calls for a Devin user the
// other hub was refused for, including calls already past selection.
func freezeDevinFreeGateFromPeer(f cliproxyauth.DevinFreeze) {
	defaultDevinFreeGate.freezeFromPeer(f.User, f.Until)
}

// freezeFromPeer latches key until until, as a local refusal with that reset
// would, without shortening a later latch already in place.
func (g *devinFreeGate) freezeFromPeer(key string, until time.Time) {
	key = strings.TrimSpace(key)
	g.mu.Lock()
	defer g.mu.Unlock()
	now := g.now()
	if key == "" || !until.After(now) {
		return
	}
	u := g.userLocked(key)
	probing := !u.frozenUntil.IsZero() && !now.Before(u.frozenUntil)
	if !probing && !until.After(u.frozenUntil) {
		return
	}
	u.frozenUntil = until
	u.nextProbe = until
	u.fragileUntil = now.Add(devinFreeFragile)
	u.notifyLocked()
	log.Infof("devin free gate: free-model limit reported by the peer hub, holding calls until %s user=%s", until.UTC().Format(time.RFC3339), key)
}
