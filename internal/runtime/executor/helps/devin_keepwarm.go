package helps

import (
	"context"
	"net/http"
	"strings"
	"time"

	"github.com/MoeForge/moego/ojson"
	cliproxyauth "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/auth"
	cliproxyexecutor "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/executor"
	log "github.com/sirupsen/logrus"
)

// Keep-warm refreshes are background calls a client sends only to keep the
// upstream prompt cache warm (the background class of devin2api's gate classes,
// github.com/hoan9an/devin2api docs/gate-classes.md at 228c8b3, MIT). They
// spend the same free-model budget as real work, so they get the lowest
// priority: a refresh goes upstream only when the Devin user is idle, the free
// gate is in its normal phase and recent admissions are under budget. Otherwise
// the hub answers at once with a deferral the client recognises and skips; the
// deferral is a terminal response, so it neither cools the login nor fails over
// to a sibling login.
const (
	// DevinRequestClassHeader carries the client's request class.
	DevinRequestClassHeader = "X-Droid-Request-Class"
	devinKeepWarmClass      = "keep-warm"
	// DevinRequestDeferredHeader marks a deferral response.
	DevinRequestDeferredHeader = "X-Droid-Request-Deferred"

	// Admissions (foreground plus keep-warm) per Devin user. The free-model
	// limiter refused at about 81 per 5 min and 377 per hour.
	devinKeepWarmBudget5m = 40
	devinKeepWarmBudget1h = 250
)

// Deferral reasons, reported in the deferral message.
const (
	DevinKeepWarmForegroundBusy = "foreground-busy"
	DevinKeepWarmGateHolding    = "free-window-holding"
	DevinKeepWarmGateRamping    = "free-window-ramping"
	DevinKeepWarmBudget5m       = "budget-5m"
	DevinKeepWarmBudget1h       = "budget-1h"
)

// IsDevinKeepWarmRequest reports whether the client marked the call as a
// keep-warm refresh.
func IsDevinKeepWarmRequest(headers http.Header) bool {
	if headers == nil {
		return false
	}
	return strings.EqualFold(strings.TrimSpace(headers.Get(DevinRequestClassHeader)), devinKeepWarmClass)
}

// AcquireDevinFreeTicket admits a call to chatModelUID on auth: a keep-warm
// refresh is admitted or deferred at once, any other call waits in the gate.
func AcquireDevinFreeTicket(ctx context.Context, auth *cliproxyauth.Auth, chatModelUID string, headers http.Header) (*DevinFreeTicket, error) {
	if IsDevinKeepWarmRequest(headers) {
		return AdmitDevinKeepWarm(auth, chatModelUID)
	}
	return AcquireDevinFreeSlot(ctx, auth, chatModelUID)
}

// AdmitDevinKeepWarm decides a keep-warm refresh without waiting. It returns
// the ticket of an admitted refresh (nil for models outside the free SWE
// family, which are not gated), or the deferral response.
func AdmitDevinKeepWarm(auth *cliproxyauth.Auth, chatModelUID string) (*DevinFreeTicket, error) {
	key := devinFreeGateKey(auth, chatModelUID)
	if key == "" {
		return nil, nil
	}
	ticket, reason := defaultDevinFreeGate.admitKeepWarm(key)
	if reason != "" {
		log.Debugf("devin free gate: keep-warm deferred (%s) user=%s", reason, key)
		return nil, DevinKeepWarmDeferral(reason)
	}
	return ticket, nil
}

func (g *devinFreeGate) admitKeepWarm(key string) (*DevinFreeTicket, string) {
	g.mu.Lock()
	defer g.mu.Unlock()
	u := g.userLocked(key)
	now := g.now()
	switch {
	case !u.frozenUntil.IsZero():
		return nil, DevinKeepWarmGateHolding
	case now.Before(u.fragileUntil):
		return nil, DevinKeepWarmGateRamping
	case u.inFlight > 0 || u.held > 0:
		return nil, DevinKeepWarmForegroundBusy
	}
	u.pruneAdmissionsLocked(now)
	if len(u.admitted) >= devinKeepWarmBudget1h {
		return nil, DevinKeepWarmBudget1h
	}
	recent := 0
	for i := len(u.admitted) - 1; i >= 0 && now.Sub(u.admitted[i]) < 5*time.Minute; i-- {
		recent++
	}
	if recent >= devinKeepWarmBudget5m {
		return nil, DevinKeepWarmBudget5m
	}
	u.recordAdmissionLocked(now)
	return &DevinFreeTicket{gate: g, key: key}, ""
}

func (u *devinFreeUser) pruneAdmissionsLocked(now time.Time) {
	drop := 0
	for drop < len(u.admitted) && now.Sub(u.admitted[drop]) >= time.Hour {
		drop++
	}
	// Only the hour budget is ever compared, so older entries beyond it are
	// never needed.
	if over := len(u.admitted) - drop - devinKeepWarmBudget1h; over > 0 {
		drop += over
	}
	if drop > 0 {
		u.admitted = append(u.admitted[:0], u.admitted[drop:]...)
	}
}

func (u *devinFreeUser) recordAdmissionLocked(now time.Time) {
	u.pruneAdmissionsLocked(now)
	if len(u.admitted) == devinKeepWarmBudget1h {
		u.admitted = append(u.admitted[:0], u.admitted[1:]...)
	}
	u.admitted = append(u.admitted, now)
}

// DevinKeepWarmDeferral is the hub's immediate answer to a deferred keep-warm
// refresh: 429 with a deferral header and error code, and no Retry-After, so
// the client skips this one refresh without pausing.
func DevinKeepWarmDeferral(reason string) error {
	body := ojson.NewDocString(`{"type":"error","error":{"type":"rate_limit_error","code":"keep_warm_deferred","message":""}}`)
	_ = body.Set("error.message", "keep-warm refresh deferred: "+reason)
	return &cliproxyexecutor.RequestTerminatedError{
		HTTPStatus: http.StatusTooManyRequests,
		Header: http.Header{
			"Content-Type":             {"application/json"},
			DevinRequestDeferredHeader: {devinKeepWarmClass},
		},
		Body: body.Bytes(),
	}
}
