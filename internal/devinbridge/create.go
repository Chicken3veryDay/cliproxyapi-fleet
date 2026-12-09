package devinbridge

import (
	"context"
	"fmt"
	"net/http"
	"strings"
	"time"

	"github.com/MoeForge/moego/ojson"
	"github.com/google/uuid"

	"github.com/router-for-me/CLIProxyAPI/v8/internal/config"
	log "github.com/sirupsen/logrus"
)

type createResult struct {
	body []byte
	err  *apiError
}

func validatePrompt(prompt string) *apiError {
	if strings.TrimSpace(prompt) == "" {
		return newAPIError(http.StatusBadRequest, "prompt must be a non-empty string")
	}
	if len(prompt) > maxPromptBytes {
		return newAPIError(http.StatusBadRequest, fmt.Sprintf("prompt exceeds %d bytes", maxPromptBytes))
	}
	return nil
}

func (b *Bridge) unknownOrg(name string) *apiError {
	e := newAPIError(http.StatusBadRequest, "unknown org: "+name)
	e.Extra = map[string]any{"orgs": b.orgNames()}
	return e
}

func (b *Bridge) haltedError() *apiError {
	halted, reason, _ := b.store.halted()
	if !halted {
		return nil
	}
	msg := "devin bridge is halted by kill switch"
	if reason != "" {
		msg += ": " + reason
	}
	return newAPIError(http.StatusServiceUnavailable, msg)
}

// Create creates a session now in orgName (or the org with the most free
// slots when empty). It returns 429 when no slot is free.
func (b *Bridge) Create(ctx context.Context, prompt, orgName string, request []byte) ([]byte, *apiError) {
	return b.createWithOrigin(ctx, prompt, orgName, request, sessionOriginAPI)
}

func (b *Bridge) createWithOrigin(ctx context.Context, prompt, orgName string, request []byte, origin string) ([]byte, *apiError) {
	if errHalt := b.haltedError(); errHalt != nil {
		return nil, errHalt
	}
	if errPrompt := validatePrompt(prompt); errPrompt != nil {
		return nil, errPrompt
	}
	request = normalizeRequest(request)
	if errReq := validateCreateRequest(request); errReq != nil {
		return nil, errReq
	}
	sessionID, explicitID := requestedSessionID(request)
	if b.cfg().FreeOnly {
		if _, errBody := buildWebappBody(sessionID, prompt, request, true); errBody != nil {
			return nil, errBody
		}
	}
	if orgName != "" {
		if _, ok := b.orgByName(orgName); !ok {
			return nil, b.unknownOrg(orgName)
		}
	}
	if len(b.cfg().ActiveOrgs()) == 0 {
		return nil, newAPIError(http.StatusServiceUnavailable, "no Devin orgs configured")
	}
	// Short-circuit idempotent retries for a session this bridge already created
	// before slot gating, rate budgeting, or any upstream POST.
	if explicitID {
		if body, errIdem, handled := b.tryIdempotentCreate(ctx, sessionID, orgName, request); handled {
			return body, errIdem
		}
	}
	b.ensureUserAgent(ctx)
	b.createMu.Lock()
	defer b.createMu.Unlock()
	if errHalt := b.haltedError(); errHalt != nil {
		return nil, errHalt
	}
	if explicitID {
		if body, errIdem, handled := b.tryIdempotentCreate(ctx, sessionID, orgName, request); handled {
			return body, errIdem
		}
	}
	if errBudget := b.createBudget(); errBudget != nil {
		return nil, errBudget
	}
	org, errSlot := b.reserveOrg(ctx, orgName)
	if errSlot != nil {
		return nil, errSlot
	}
	b.throttle(ctx, org.Name)
	b.spendCreate()
	return b.createWebapp(ctx, org, prompt, request, sessionID, explicitID, origin)
}

func (b *Bridge) tryIdempotentCreate(ctx context.Context, sessionID, orgName string, request []byte) ([]byte, *apiError, bool) {
	var recordedOrg string
	var ok bool
	if b.cfg().FreeOnly {
		recordedOrg, ok = b.store.freeSessionOrg(sessionID)
	} else {
		recordedOrg, ok = b.store.sessionOrg(sessionID)
	}
	if ok {
		if orgName != "" {
			if reqOrg, okReq := b.orgByName(orgName); okReq && reqOrg.Name != recordedOrg {
				return nil, newAPIError(http.StatusConflict, fmt.Sprintf("session_id %s already belongs to org %s", sessionID, recordedOrg)), true
			}
		}
		org, okOrg := b.orgByName(recordedOrg)
		if !okOrg {
			return nil, newAPIError(http.StatusConflict, fmt.Sprintf("session_id %s belongs to unconfigured org %s", sessionID, recordedOrg)), true
		}
		return b.idempotentCreatedResponse(org, sessionID, request), nil, true
	}
	// If a prior bridge-initiated create attempt left a pending record and the
	// session now exists upstream, recover it idempotently without slot gating.
	if rec, pending := b.store.pendingCreate(sessionID); pending {
		if orgName != "" {
			if reqOrg, okReq := b.orgByName(orgName); okReq && reqOrg.Name != rec.Org {
				return nil, newAPIError(http.StatusConflict, fmt.Sprintf("session_id %s has a pending create in org %s", sessionID, rec.Org)), true
			}
		}
		if org, okOrg := b.orgByName(rec.Org); okOrg && b.sessionExists(ctx, org, sessionID) {
			b.store.clearPendingCreate(sessionID)
			return b.createdResponseWithOrigin(org, sessionID, []byte(`{"recovered":true}`), request, rec.Origin), nil, true
		}
	}
	return nil, nil, false
}

func newSessionID() string {
	return "devin-" + strings.ReplaceAll(uuid.NewString(), "-", "")
}

func requestedSessionID(request []byte) (string, bool) {
	if v := ojson.GetBytes(request, "session_id"); v.Exists() && v.Type == ojson.String {
		if id := strings.TrimSpace(v.String()); id != "" && validSessionID(id) {
			return id, true
		}
	}
	return newSessionID(), false
}

func normalizeRequest(request []byte) []byte {
	if len(request) == 0 {
		return []byte(`{}`)
	}
	return request
}

// reserveOrg picks the target org and checks it has a free slot. The caller holds createMu.
func (b *Bridge) reserveOrg(ctx context.Context, orgName string) (config.DevinBridgeOrg, *apiError) {
	if orgName == "" {
		org, ok := b.pickOrg(ctx)
		if !ok {
			return config.DevinBridgeOrg{}, newAPIError(http.StatusTooManyRequests, "no free slots in any org")
		}
		return org, nil
	}
	org, known := b.orgByName(orgName)
	if !known {
		// The org was removed by a config reload after the request was checked.
		return config.DevinBridgeOrg{}, b.unknownOrg(orgName)
	}
	if rec, stopped := b.store.stoppedOrg(org.Name); stopped {
		return config.DevinBridgeOrg{}, newAPIError(http.StatusServiceUnavailable, fmt.Sprintf("org %s is stopped after refusal: %s", org.Name, rec.Reason))
	}
	n, limit, _, errCount := b.orgSlotCount(ctx, org)
	if errCount != nil {
		return config.DevinBridgeOrg{}, newAPIError(http.StatusBadGateway, errCount.Error())
	}
	if n >= limit {
		return config.DevinBridgeOrg{}, newAPIError(http.StatusTooManyRequests, fmt.Sprintf("org %s is at capacity (%d/%d)", org.Name, n, limit))
	}
	return org, nil
}

// throttle keeps creates in one org at least minCreateGap apart. The caller holds createMu.
func (b *Bridge) throttle(ctx context.Context, org string) {
	if last, ok := b.lastCreate[org]; ok {
		b.sleep(ctx, b.minCreateGap-b.now().Sub(last))
	}
	b.lastCreate[org] = b.now()
}

// Enqueue stores a create for the dispatcher and returns its ticket. With
// wait set it also returns a channel that receives the create result; the
// channel is registered before the dispatcher can see the ticket.
func (b *Bridge) Enqueue(prompt, orgName string, request []byte, wait bool) (Ticket, chan createResult, *apiError) {
	if errHalt := b.haltedError(); errHalt != nil {
		return Ticket{}, nil, errHalt
	}
	if errPrompt := validatePrompt(prompt); errPrompt != nil {
		return Ticket{}, nil, errPrompt
	}
	request = normalizeRequest(request)
	if errReq := validateCreateRequest(request); errReq != nil {
		return Ticket{}, nil, errReq
	}
	sessionID, _ := requestedSessionID(request)
	if b.cfg().FreeOnly {
		if _, errBody := buildWebappBody(sessionID, prompt, request, true); errBody != nil {
			return Ticket{}, nil, errBody
		}
	}
	if orgName != "" {
		if _, ok := b.orgByName(orgName); !ok {
			return Ticket{}, nil, b.unknownOrg(orgName)
		}
	}
	limit := b.cfg().EffectiveMaxQueued()
	var ch chan createResult
	b.waitersMu.Lock()
	t, errEnqueue := b.store.enqueue(prompt, orgName, sessionID, request, b.now(), limit)
	if errEnqueue == nil && wait {
		ch = make(chan createResult, 1)
		b.waiters[t.ID] = ch
	}
	b.waitersMu.Unlock()
	if errEnqueue != nil {
		return Ticket{}, nil, newAPIError(http.StatusTooManyRequests, fmt.Sprintf("queue is full (%d tickets, max-queued)", limit))
	}
	b.wake()
	return t, ch, nil
}

// Wait blocks until the ticket's create finishes, ctx ends or timeout passes.
// ok is false when the ticket is still queued.
func (b *Bridge) Wait(ctx context.Context, ticket int64, ch chan createResult, timeout time.Duration) (createResult, bool) {
	defer func() {
		b.waitersMu.Lock()
		if b.waiters[ticket] == ch {
			delete(b.waiters, ticket)
		}
		b.waitersMu.Unlock()
	}()
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	select {
	case res := <-ch:
		return res, true
	case <-timer.C:
	case <-ctx.Done():
	case <-b.done:
	}
	return createResult{}, false
}

func (b *Bridge) findTicket(id int64) (Ticket, bool) {
	for _, t := range b.store.tickets() {
		if t.ID == id {
			return t, true
		}
	}
	return Ticket{}, false
}

// CancelTicket removes a queued or failed ticket. A ticket whose session is
// being created right now cannot be cancelled (409).
func (b *Bridge) CancelTicket(id int64) *apiError {
	b.inflightMu.Lock()
	defer b.inflightMu.Unlock()
	if b.inflight == id {
		return newAPIError(http.StatusConflict, "ticket is being created right now; terminate the session instead")
	}
	if _, ok := b.findTicket(id); !ok {
		return newAPIError(http.StatusNotFound, "ticket not found")
	}
	b.store.remove(id)
	b.notify(id, createResult{err: newAPIError(http.StatusGone, "ticket cancelled")})
	return nil
}

// Tickets returns the queue; prompts are cut to 80 characters.
func (b *Bridge) Tickets() []Ticket {
	tickets := b.store.tickets()
	for i := range tickets {
		if r := []rune(tickets[i].Prompt); len(r) > 80 {
			tickets[i].Prompt = string(r[:80])
		}
		tickets[i].Request = nil
	}
	return tickets
}

func (b *Bridge) notify(id int64, res createResult) {
	b.waitersMu.Lock()
	ch, ok := b.waiters[id]
	delete(b.waiters, id)
	b.waitersMu.Unlock()
	if ok {
		ch <- res
	}
}

func (b *Bridge) wake() {
	select {
	case b.kick <- struct{}{}:
	default:
	}
}

func (b *Bridge) dispatchLoop() {
	defer b.wg.Done()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() {
		<-b.done
		cancel()
	}()
	ticker := time.NewTicker(b.dispatchInterval)
	defer ticker.Stop()
	for {
		for b.dispatchOnce(ctx) {
		}
		select {
		case <-b.done:
			return
		case <-ticker.C:
		case <-b.kick:
		}
	}
}

// dispatchOnce creates the oldest queued ticket that can go now. A ticket
// waiting for a full org does not hold back later tickets for other orgs. It
// reports whether it made progress, so the loop can go straight on.
func (b *Bridge) dispatchOnce(ctx context.Context) bool {
	if !b.cfg().Enabled {
		return false
	}
	if halted, _, _ := b.store.halted(); halted {
		return false
	}
	queued := b.store.queued()
	if len(queued) == 0 {
		return false
	}
	cfg := b.cfg()
	for _, t := range queued {
		if maxAttempts := cfg.EffectiveMaxTicketAttempts(); t.Attempts >= maxAttempts {
			b.failTicket(t.ID, fmt.Sprintf("max attempts (%d) exceeded: %s", maxAttempts, t.LastError))
			return true
		}
		if t.Org != "" {
			if _, known := b.orgByName(t.Org); !known {
				b.failTicket(t.ID, "unknown org: "+t.Org)
				return true
			}
		}
		if maxAge := cfg.EffectiveMaxTicketAge(); maxAge > 0 && b.now().Sub(t.EnqueuedAt) > maxAge {
			b.failTicket(t.ID, fmt.Sprintf("waited longer than %s for a free slot (max-ticket-age)", maxAge))
			return true
		}
	}

	b.ensureUserAgent(ctx)
	full := map[string]bool{}
	for _, t := range queued {
		if full[t.Org] || full[""] && t.Org == "" {
			continue
		}
		b.createMu.Lock()
		if _, explicitID := requestedSessionID(t.Request); explicitID {
			if body, errIdem, handled := b.tryIdempotentCreate(ctx, t.SessionID, t.Org, t.Request); handled {
				b.createMu.Unlock()
				if !b.beginAttempt(t.ID) {
					continue
				}
				progressed := b.finishAttempt(t, ojson.GetBytes(body, "org").String(), body, errIdem)
				b.endAttempt()
				return progressed
			}
		}
		if errBudget := b.createBudget(); errBudget != nil {
			b.createMu.Unlock()
			return false
		}
		org, errSlot := b.reserveOrg(ctx, t.Org)
		if errSlot != nil {
			b.createMu.Unlock()
			// No free slot (or the org list is unreadable): keep waiting
			// without spending an attempt, and try tickets for other orgs.
			full[t.Org] = true
			if errSlot.Status != http.StatusTooManyRequests {
				b.store.update(t.ID, func(st *Ticket) { st.LastError = errSlot.Detail })
			}
			continue
		}
		if !b.beginAttempt(t.ID) {
			b.createMu.Unlock()
			continue
		}
		b.throttle(ctx, org.Name)
		b.spendCreate()
		_, explicitID := requestedSessionID(t.Request)
		body, errCreate := b.createWebapp(ctx, org, t.Prompt, t.Request, t.SessionID, explicitID, sessionOriginAPI)
		b.createMu.Unlock()
		// The ticket stays in flight (not cancellable) until its outcome is recorded.
		progressed := b.finishAttempt(t, org.Name, body, errCreate)
		b.endAttempt()
		return progressed
	}
	return false
}

// finishAttempt records the outcome of a ticket's create attempt.
func (b *Bridge) finishAttempt(t Ticket, org string, body []byte, errCreate *apiError) bool {
	if errCreate == nil {
		b.store.remove(t.ID)
		log.Infof("devin bridge: ticket %d created a session in %s", t.ID, org)
		b.notify(t.ID, createResult{body: body})
		return true
	}
	log.Warnf("devin bridge: ticket %d create failed (%d): %s", t.ID, errCreate.Status, errCreate.Detail)
	if errCreate.Status == http.StatusBadRequest {
		b.failTicket(t.ID, fmt.Sprintf("unrecoverable %d: %s", errCreate.Status, errCreate.Detail))
		return true
	}
	b.store.update(t.ID, func(st *Ticket) { st.LastError = errCreate.Detail })
	return false
}

// beginAttempt marks a ticket in flight; false means it was cancelled meanwhile.
func (b *Bridge) beginAttempt(id int64) bool {
	b.inflightMu.Lock()
	defer b.inflightMu.Unlock()
	if !b.store.startAttempt(id) {
		return false
	}
	b.inflight = id
	return true
}

func (b *Bridge) endAttempt() {
	b.inflightMu.Lock()
	b.inflight = 0
	b.inflightMu.Unlock()
}

func (b *Bridge) failTicket(id int64, reason string) {
	b.store.fail(id, reason, b.now(), b.cfg().EffectiveMaxQueued())
	b.notify(id, createResult{err: newAPIError(http.StatusServiceUnavailable, "ticket failed: "+reason)})
}

// Health reports the webapp token, the v1 keys, free slots and the queue.
func (b *Bridge) Health(ctx context.Context) map[string]any {
	webappStatus, webappErr := b.probeWebapp(ctx)
	_, source := b.webappToken()
	_, tokenSetAt := b.store.webappToken()
	ua, uaSource := b.userAgent()
	_, _, uaAt := b.store.userAgent()
	webapp := map[string]any{"status": webappStatus, "token_source": source, "user_agent": ua, "user_agent_source": uaSource}
	if !uaAt.IsZero() && uaSource != uaSourceConfig {
		webapp["user_agent_checked_at"] = uaAt
	}
	if webappErr != "" {
		webapp["error"] = webappErr
	}
	if !tokenSetAt.IsZero() {
		webapp["token_refreshed_at"] = tokenSetAt
	}
	free := map[string]any{}
	stoppedOrgs := map[string]StoppedOrg{}
	freeSlotSources := map[string]string{}
	freeSlotDrift := false
	for name, slots := range b.OrgsStatus(ctx) {
		free[name] = slots.Free
		if slots.FreeSlotSource != "" {
			freeSlotSources[name] = slots.FreeSlotSource
			if slots.FreeSlotSource == "list-fallback" {
				freeSlotDrift = true
			}
		}
		if slots.Stopped {
			rec := StoppedOrg{Reason: slots.StoppedReason}
			if slots.StoppedAt != nil {
				rec.At = *slots.StoppedAt
			}
			stoppedOrgs[name] = rec
		}
	}
	queued, failed := 0, 0
	for _, t := range b.store.tickets() {
		if t.Status == ticketFailed {
			failed++
		} else {
			queued++
		}
	}
	halted, haltedReason, haltedAt := b.store.halted()
	out := map[string]any{
		"ok":          !halted,
		"model":       b.modelID(),
		"model_label": b.modelLabel(),
		"free_only":   b.cfg().FreeOnly,
		"halted":      halted,
		"webapp":      webapp,
		"v1":          b.probeV1(ctx),
		"orgs":        free,
		"queued":      queued,
		"failed":      failed,
	}
	if b.cfg().FreeOnly {
		out["reasoning_effort"] = freeReasoningEffort
		if len(freeSlotSources) > 0 {
			out["free_slot_sources"] = freeSlotSources
		}
		if freeSlotDrift {
			out["free_slot_source"] = "list-fallback"
			out["free_slot_drift"] = true
		} else if len(freeSlotSources) > 0 {
			out["free_slot_source"] = "toggleable-agent-versions"
		}
	}
	if halted {
		out["halted_reason"] = haltedReason
		if !haltedAt.IsZero() {
			out["halted_at"] = haltedAt
		}
	}
	if len(stoppedOrgs) > 0 {
		out["stopped_orgs"] = stoppedOrgs
	}
	return out
}

// probeV1 validates each org key with a cheap list call. Cached for probeCacheTTL.
func (b *Bridge) probeV1(ctx context.Context) map[string]string {
	b.v1Probe.mu.Lock()
	defer b.v1Probe.mu.Unlock()
	if b.v1Probe.status != nil && b.now().Sub(b.v1Probe.checkedAt) < probeCacheTTL {
		return b.v1Probe.status
	}
	out := map[string]string{}
	for _, org := range b.cfg().ActiveOrgs() {
		path := "/v1/sessions?limit=1"
		if isSessionToken(org.APIKey) {
			path = "/v3/organizations/" + org.OrgID + "/sessions?first=1"
		}
		resp := b.v1(ctx, org.APIKey, http.MethodGet, path, nil, 1)
		switch {
		case resp.ok():
			out[org.Name] = "ok"
		case resp.Status == http.StatusUnauthorized || resp.Status == http.StatusForbidden:
			out[org.Name] = "invalid"
		default:
			out[org.Name] = "error: " + resp.detail()
		}
	}
	b.v1Probe.status = out
	b.v1Probe.checkedAt = b.now()
	return out
}
