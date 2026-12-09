package devinbridge

import (
	"context"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/MoeForge/moego/ojson"
	"github.com/google/uuid"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/config"
	log "github.com/sirupsen/logrus"
)

const (
	maxPromptBytes      = 128 << 10
	freeDevinMode       = "free-for-teams"
	freeModelID         = "devin-free"
	freeModelLabel      = "Free (powered by SWE 2.1)"
	freeReasoningEffort = "low"

	webappStatusUnknown     = "unknown"
	webappStatusOK          = "ok"
	webappStatusExpired     = "expired"
	webappStatusDrift       = "drift"
	webappStatusError       = "error"
	webappStatusUnavailable = "unavailable"
)

// webappBodyKeys are create options that belong at the top level of the
// webapp create body. Everything the client sends under "additional_args" is
// merged into additional_args as is.
var webappBodyKeys = []string{
	"title", "snapshot_id", "playbook_id", "skill_ref", "environment_id",
	"detached", "budget_id", "unlisted", "secure_mode_profile_id",
	"platform_explicitly_set", "automation_id", "devin_app", "app_sharing",
	"parent_context", "repos", "tags", "rich_content", "board_ticket_ids",
	"session_secrets", "slack_channel_id", "slack_team_id", "devices",
}

// webappArgKeys are shorthand create options for additional_args.
var webappArgKeys = []string{"devin_mode", "planning_mode", "planner_type"}

type webappState struct {
	mu        sync.Mutex
	status    string
	err       string
	checkedAt time.Time
}

func (w *webappState) set(status, errText string, at time.Time) {
	w.mu.Lock()
	w.status, w.err, w.checkedAt = status, errText, at
	w.mu.Unlock()
}

func (w *webappState) get() (string, string, time.Time) {
	w.mu.Lock()
	defer w.mu.Unlock()
	status := w.status
	if status == "" {
		status = webappStatusUnknown
	}
	return status, w.err, w.checkedAt
}

func (w *webappState) invalidate() {
	w.mu.Lock()
	w.checkedAt = time.Time{}
	w.mu.Unlock()
}

// webappToken returns the auth1 token: a token refreshed from Chrome wins over
// the configured seed.
func (b *Bridge) webappToken() (token, source string) {
	if stored, _ := b.store.webappToken(); stored != "" {
		return stored, "refreshed"
	}
	if seed := strings.TrimSpace(b.cfg().WebappToken); seed != "" {
		return seed, "config"
	}
	return "", "none"
}

func (b *Bridge) webappHeaders(org config.DevinBridgeOrg, token string) http.Header {
	base := b.cfg().EffectiveWebappBaseURL()
	page := "/org/" + org.Name
	h := http.Header{}
	h.Set("Authorization", "Bearer "+token)
	h.Set("Content-Type", "application/json")
	h.Set("Accept", "application/json")
	h.Set("x-cog-org-id", org.OrgID)
	h.Set("x-cog-client", "web")
	h.Set("x-cog-client-os", "linux")
	h.Set("x-cog-client-page", page)
	h.Set("x-cog-page-load-id", uuid.NewString())
	h.Set("Origin", base)
	h.Set("Referer", base+page)
	ua, _ := b.userAgent()
	h.Set("User-Agent", ua)
	return h
}

// buildWebappBody builds the webapp create body from the client's create
// request. The client picks the session id, which makes retries of the same
// body idempotent. When freeOnly is true, devin_mode is locked to
// "free-for-teams" and any other requested mode is rejected fail-closed.
func buildWebappBody(sessionID, prompt string, request []byte, freeOnly bool) ([]byte, *apiError) {
	defaultMode := "normal"
	if freeOnly {
		defaultMode = freeDevinMode
	}
	doc := ojson.NewDocString(`{"title":null,"snapshot_id":null,"playbook_id":null,"additional_args":{"planning_mode":"automatic","planner_type":"fast","devin_mode":"` + defaultMode + `"}}`)
	if errSet := doc.Set("devin_id", sessionID); errSet != nil {
		return nil, newAPIError(http.StatusInternalServerError, "build create body: "+errSet.Error())
	}
	if errSet := doc.Set("user_message", prompt); errSet != nil {
		return nil, newAPIError(http.StatusInternalServerError, "build create body: "+errSet.Error())
	}
	req := ojson.ParseBytes(request)
	for _, key := range webappBodyKeys {
		if v := req.Get(key); v.Exists() {
			if errSet := doc.SetRaw(key, v.Raw); errSet != nil {
				return nil, newAPIError(http.StatusBadRequest, "invalid "+key)
			}
		}
	}
	if args := req.Get("additional_args"); args.Exists() && args.Type != ojson.Null {
		if !args.IsObject() {
			return nil, newAPIError(http.StatusBadRequest, "additional_args must be an object")
		}
		var errArg error
		var errMode *apiError
		args.ForEach(func(k, v ojson.Result) bool {
			if freeOnly && k.String() == "devin_mode" && v.Type != ojson.Null {
				if v.Type != ojson.String || strings.TrimSpace(v.String()) != freeDevinMode {
					errMode = newAPIError(http.StatusBadRequest, "free-only mode enabled: devin_mode must be "+freeDevinMode)
					return false
				}
			}
			errArg = doc.SetRaw("additional_args."+ojson.Escape(k.String()), v.Raw)
			return errArg == nil
		})
		if errMode != nil {
			return nil, errMode
		}
		if errArg != nil {
			return nil, newAPIError(http.StatusBadRequest, "invalid additional_args")
		}
	}
	for _, key := range webappArgKeys {
		v := req.Get(key)
		if !v.Exists() {
			continue
		}
		if v.Type != ojson.String || strings.TrimSpace(v.String()) == "" {
			return nil, newAPIError(http.StatusBadRequest, key+" must be a non-empty string")
		}
		if freeOnly && key == "devin_mode" && strings.TrimSpace(v.String()) != freeDevinMode {
			return nil, newAPIError(http.StatusBadRequest, "free-only mode enabled: devin_mode must be "+freeDevinMode)
		}
		if errSet := doc.Set("additional_args."+key, v.String()); errSet != nil {
			return nil, newAPIError(http.StatusBadRequest, "invalid "+key)
		}
	}
	if freeOnly {
		// Final fail-closed check: never allow a non-free devin_mode through.
		if errSet := doc.Set("additional_args.devin_mode", freeDevinMode); errSet != nil {
			return nil, newAPIError(http.StatusInternalServerError, "build create body: "+errSet.Error())
		}
	}
	return doc.Bytes(), nil
}

// createWebapp creates session sessionID in org through the webapp endpoint.
// Every attempt, including retries and later ticket attempts, sends the same
// id. On an auth rejection it refreshes the token from Chrome once and retries.
// When a create fails without a clear answer, it asks the v1 API whether the
// session exists before reporting a failure, so a lost response is never
// mistaken for a failed create. Recovery and session registration only trust
// IDs that have a bridge-recorded pending create.
func (b *Bridge) createWebapp(ctx context.Context, org config.DevinBridgeOrg, prompt string, request []byte, sessionID string, explicitID bool, origin string) ([]byte, *apiError) {
	if origin == "" {
		origin = sessionOriginAPI
	}
	freeOnly := b.cfg().FreeOnly
	body, errBody := buildWebappBody(sessionID, prompt, request, freeOnly)
	if errBody != nil {
		return nil, errBody
	}
	priorPending, hadPriorPending := b.store.pendingCreate(sessionID)
	if hadPriorPending && priorPending.Org != "" && priorPending.Org != org.Name {
		if explicitID {
			return nil, newAPIError(http.StatusConflict, fmt.Sprintf("session_id %s has a pending create in org %s", sessionID, priorPending.Org))
		}
		if priorOrg, okPrior := b.orgByName(priorPending.Org); okPrior && b.sessionExists(ctx, priorOrg, sessionID) {
			b.store.clearPendingCreate(sessionID)
			log.Warnf("devin bridge: create of %s already exists in %s from prior attempt; treating it as created", sessionID, priorOrg.Name)
			return b.createdResponseWithOrigin(priorOrg, sessionID, []byte(`{"recovered":true}`), request, priorPending.Origin), nil
		}
	}
	if explicitID && !hadPriorPending {
		switch state, detail := b.checkSessionExists(ctx, org, sessionID); state {
		case sessionExistsYes:
			return nil, newAPIError(http.StatusConflict, fmt.Sprintf("session_id %s already exists upstream", sessionID))
		case sessionExistsUnknown:
			apiErr := newAPIError(http.StatusServiceUnavailable, fmt.Sprintf("could not verify whether session_id %s exists upstream: %s", sessionID, detail))
			apiErr.Retryable = true
			return nil, apiErr
		}
	}
	token, _ := b.webappToken()
	if token == "" {
		refreshed, errRefresh := b.refreshToken(ctx, "", true)
		if errRefresh != nil {
			msg := "no webapp token configured and refresh failed: " + errRefresh.Error()
			b.webapp.set(webappStatusUnavailable, msg, b.now())
			return nil, newAPIError(http.StatusServiceUnavailable, msg)
		}
		token = refreshed
	}
	b.spendCreate()
	b.store.recordPendingCreate(sessionID, org.Name, origin, b.now())
	url := b.cfg().EffectiveWebappBaseURL() + "/api/sessions"
	resp := b.call(ctx, http.MethodPost, url, b.webappHeaders(org, token), body, b.retryAttempts)
	if resp.Status == http.StatusUnauthorized || resp.Status == http.StatusForbidden {
		if resp.Status == http.StatusForbidden && isOrgRefusalBody(resp.Body) {
			b.store.clearPendingCreate(sessionID)
			msg := "org refused session create: " + resp.detail()
			b.recordOrgRefusal(org.Name, msg)
			apiErr := upstreamError(resp)
			apiErr.Detail = msg
			return nil, apiErr
		}
		log.Warnf("devin bridge: webapp token rejected (%d), refreshing", resp.Status)
		refreshed, errRefresh := b.refreshToken(ctx, token, true)
		if errRefresh != nil {
			b.store.clearPendingCreate(sessionID)
			target := "Chrome"
			if strings.TrimSpace(b.cfg().LocalStorageDir) != "" {
				target = "browser"
			}
			msg := fmt.Sprintf("webapp token rejected (%d) and refresh from %s failed: %s", resp.Status, target, errRefresh)
			b.webapp.set(webappStatusExpired, msg, b.now())
			return nil, newAPIError(http.StatusServiceUnavailable, msg)
		}
		if refreshed == token {
			b.store.clearPendingCreate(sessionID)
			msg := fmt.Sprintf("webapp token rejected (%d) and browser holds the same token; log in to app.devin.ai again", resp.Status)
			b.webapp.set(webappStatusExpired, msg, b.now())
			return nil, newAPIError(http.StatusServiceUnavailable, msg)
		}
		resp = b.call(ctx, http.MethodPost, url, b.webappHeaders(org, refreshed), body, b.retryAttempts)
		if resp.Status == http.StatusUnauthorized || resp.Status == http.StatusForbidden {
			if resp.Status == http.StatusForbidden && isOrgRefusalBody(resp.Body) {
				b.store.clearPendingCreate(sessionID)
				msg := "org refused session create: " + resp.detail()
				b.recordOrgRefusal(org.Name, msg)
				apiErr := upstreamError(resp)
				apiErr.Detail = msg
				return nil, apiErr
			}
			b.store.clearPendingCreate(sessionID)
			msg := fmt.Sprintf("webapp token rejected (%d) even after refresh; log in to app.devin.ai again", resp.Status)
			b.webapp.set(webappStatusExpired, msg, b.now())
			return nil, newAPIError(http.StatusServiceUnavailable, msg)
		}
	}
	if !resp.ok() {
		// Never adopt a foreign existing session on a first-attempt 409 for an explicit ID.
		if resp.Status == http.StatusConflict && explicitID && !hadPriorPending {
			b.store.clearPendingCreate(sessionID)
			return nil, newAPIError(http.StatusConflict, fmt.Sprintf("session_id %s already exists upstream", sessionID))
		}
		if rec, okPending := b.store.pendingCreate(sessionID); okPending && rec.Org == org.Name && b.sessionExists(ctx, org, sessionID) {
			b.store.clearPendingCreate(sessionID)
			log.Warnf("devin bridge: create of %s answered %s but the session exists; treating it as created", sessionID, resp.short())
			return b.createdResponseWithOrigin(org, sessionID, []byte(`{"recovered":true}`), request, rec.Origin), nil
		}
		if isOrgRefusal(resp.Status, resp.Body) {
			b.store.clearPendingCreate(sessionID)
			msg := "org refused session create: " + resp.detail()
			b.recordOrgRefusal(org.Name, msg)
			apiErr := upstreamError(resp)
			apiErr.Detail = msg
			return nil, apiErr
		}
		if resp.Err != nil || resp.Status >= 500 {
			// The outcome is unknown: hold the slot until the list shows the truth,
			// and keep PendingCreate so an idempotent retry can recover it.
			b.rememberRecent(sessionID, org.Name)
			b.invalidateList(org.Name)
		} else {
			b.store.clearPendingCreate(sessionID)
		}
		msg := "webapp create failed: " + resp.detail()
		b.webapp.set(webappStatusError, msg, b.now())
		apiErr := upstreamError(resp)
		apiErr.Detail = msg
		return nil, apiErr
	}
	parsed := ojson.ParseBytes(resp.Body)
	gotID := parsed.Get("devin_id").String()
	if !parsed.IsObject() || !validSessionID(gotID) {
		msg := "webapp create returned 2xx without a valid devin_id; the endpoint may have changed"
		b.webapp.set(webappStatusDrift, msg, b.now())
		b.rememberRecent(sessionID, org.Name)
		b.invalidateList(org.Name)
		apiErr := newAPIError(http.StatusBadGateway, msg)
		apiErr.Extra = map[string]any{"raw": redactSecrets(truncateBytes(resp.Body, maxEchoBytes))}
		return nil, apiErr
	}
	if isNew := parsed.Get("is_new_session"); isNew.Exists() && isNew.Type == ojson.False && !hadPriorPending {
		b.store.clearPendingCreate(sessionID)
		return nil, newAPIError(http.StatusConflict, fmt.Sprintf("session_id %s already exists upstream", gotID))
	}
	b.store.clearPendingCreate(sessionID)
	b.webapp.set(webappStatusOK, "", b.now())
	return b.createdResponseWithOrigin(org, gotID, resp.Body, request, origin), nil
}

// isOrgRefusal reports whether an upstream error status/body represents a
// quota, billing, plan, or rate-limit refusal that should stop further starts
// on that org until explicitly resumed.
func isOrgRefusal(status int, body []byte) bool {
	if status == http.StatusPaymentRequired || status == http.StatusTooManyRequests {
		return true
	}
	if status >= 400 && status < 500 && isOrgRefusalBody(body) {
		return true
	}
	return false
}

func refusalTextFromBody(body []byte) string {
	parsed := ojson.ParseBytes(body)
	if parsed.IsObject() {
		var parts []string
		for _, path := range []string{"detail", "message", "code", "error.message", "error.detail", "error.code"} {
			if v := parsed.Get(path); v.Exists() && v.Type == ojson.String {
				if s := strings.TrimSpace(v.String()); s != "" {
					parts = append(parts, s)
				}
			}
		}
		if len(parts) > 0 {
			return strings.ToLower(strings.Join(parts, " "))
		}
	}
	return strings.ToLower(string(body))
}

func hasWord(text, word string) bool {
	for i := 0; i < len(text); {
		idx := strings.Index(text[i:], word)
		if idx < 0 {
			return false
		}
		start := i + idx
		end := start + len(word)
		leftOK := start == 0 || !isWordChar(text[start-1])
		rightOK := end == len(text) || !isWordChar(text[end])
		if leftOK && rightOK {
			return true
		}
		i = start + 1
	}
	return false
}

func isWordChar(b byte) bool {
	return (b >= 'a' && b <= 'z') || (b >= 'A' && b <= 'Z') || (b >= '0' && b <= '9') || b == '_'
}

func isOrgRefusalBody(body []byte) bool {
	lower := refusalTextFromBody(body)
	for _, phrase := range []string{
		"rate limit",
		"rate_limit",
		"limit reached",
		"limit exceeded",
		"usage limit",
		"session limit",
		"concurrent limit",
		"concurrent session",
		"free tier",
		"free (powered by",
		"only for sessions a person starts",
		"not eligible",
		"free_for_teams",
		"free-for-teams",
		"payment required",
		"payment declined",
		"out of credits",
		"insufficient credits",
		"credits exhausted",
		"upgrade your plan",
		"plan upgrade",
		"account suspended",
		"org suspended",
		"organization suspended",
		"contract expired",
	} {
		if strings.Contains(lower, phrase) {
			return true
		}
	}
	for _, word := range []string{"quota", "billing"} {
		if hasWord(lower, word) {
			return true
		}
	}
	return false
}

func (b *Bridge) recordOrgRefusal(orgName, reason string) {
	b.store.stopOrg(orgName, reason, b.now())
	log.WithFields(log.Fields{"org": orgName, "model": b.modelID()}).Warnf("devin bridge: stopped org %s on refusal: %s", orgName, reason)
}

func (b *Bridge) modelID() string {
	if b.cfg().FreeOnly {
		return freeModelID
	}
	return "devin-webapp"
}

func (b *Bridge) modelLabel() string {
	if b.cfg().FreeOnly {
		return freeModelLabel
	}
	return "Devin Webapp"
}

func requestedReasoningEffort(request []byte) string {
	v := ojson.GetBytes(request, "reasoning_effort")
	if !v.Exists() || v.Type != ojson.String {
		return ""
	}
	return strings.ToLower(strings.TrimSpace(v.String()))
}

func isHigherThanLowReasoning(effort string) bool {
	switch effort {
	case "medium", "high", "xhigh", "max":
		return true
	default:
		return false
	}
}

// createdResponse records a created session and builds the route response.
func (b *Bridge) createdResponse(org config.DevinBridgeOrg, id string, upstream, request []byte) []byte {
	return b.createdResponseWithOrigin(org, id, upstream, request, sessionOriginAPI)
}

func (b *Bridge) createdResponseWithOrigin(org config.DevinBridgeOrg, id string, upstream, request []byte, origin string) []byte {
	if b.cfg().FreeOnly {
		b.store.rememberFreeSessionWithOrigin(id, org.Name, origin)
	} else {
		b.store.rememberSession(id, org.Name)
	}
	b.rememberRecent(id, org.Name)
	b.invalidateList(org.Name)
	doc, fields := b.buildCreatedResponseDoc(org, id, upstream, request)
	log.WithFields(fields).Info("devin bridge: created session")
	return doc.Bytes()
}

func (b *Bridge) idempotentCreatedResponse(org config.DevinBridgeOrg, id string, request []byte) []byte {
	doc, fields := b.buildCreatedResponseDoc(org, id, []byte(`{"idempotent":true}`), request)
	log.WithFields(fields).Info("devin bridge: returned existing session idempotently")
	return doc.Bytes()
}

func (b *Bridge) buildCreatedResponseDoc(org config.DevinBridgeOrg, id string, upstream, request []byte) (*ojson.Doc, log.Fields) {
	doc := ojson.NewDoc(upstream)
	_ = doc.Set("devin_id", id)
	_ = doc.Set("session_id", id)
	_ = doc.Set("org", org.Name)
	_ = doc.Set("origin", "web")
	_ = doc.Set("model", b.modelID())
	_ = doc.Set("model_label", b.modelLabel())
	fields := log.Fields{"org": org.Name, "session_id": id, "model": b.modelID(), "model_label": b.modelLabel()}
	if b.cfg().FreeOnly {
		_ = doc.Set("devin_mode", freeDevinMode)
		_ = doc.Set("reasoning_effort", freeReasoningEffort)
		fields["reasoning_effort"] = freeReasoningEffort
		if reqEffort := requestedReasoningEffort(request); isHigherThanLowReasoning(reqEffort) {
			_ = doc.Set("requested_reasoning_effort", reqEffort)
			_ = doc.Set("reasoning_downgraded", true)
			_ = doc.Set("notice", fmt.Sprintf("requested reasoning_effort %q is unavailable on %s; pinned to %s", reqEffort, freeModelLabel, freeReasoningEffort))
			fields["requested_reasoning_effort"] = reqEffort
			fields["reasoning_downgraded"] = true
		}
	}
	return doc, fields
}

type sessionExistsState int

const (
	sessionExistsMissing sessionExistsState = iota
	sessionExistsYes
	sessionExistsUnknown
)

// checkSessionExists asks the org's session API once whether org has session id,
// distinguishing confirmed absence (404/410, or Devin v3's 403 Forbidden/Unauthorized
// for unknown session IDs) from lookup failures (5xx, 429, 401, network).
func (b *Bridge) checkSessionExists(ctx context.Context, org config.DevinBridgeOrg, id string) (sessionExistsState, string) {
	resp := b.getOrgSession(ctx, org, id, 1)
	switch {
	case resp.ok():
		return sessionExistsYes, ""
	case resp.Err == nil && (resp.Status == http.StatusNotFound || resp.Status == http.StatusGone || isV3MissingSession(org, resp)):
		return sessionExistsMissing, ""
	default:
		return sessionExistsUnknown, resp.detail()
	}
}

// isV3MissingSession reports whether a v3 GET /v3/organizations/{org}/sessions/{id}
// response matches Devin v3's live unknown-session response (HTTP 403 with
// detail "Unauthorized", returned for nonexistent session IDs to avoid leaking
// cross-org existence).
func isV3MissingSession(org config.DevinBridgeOrg, resp upstreamResponse) bool {
	if !isSessionToken(org.APIKey) || resp.Status != http.StatusForbidden {
		return false
	}
	parsed := ojson.ParseBytes(resp.Body)
	if !parsed.IsObject() {
		return false
	}
	detail := strings.TrimSpace(parsed.Get("detail").String())
	return strings.EqualFold(detail, "unauthorized")
}

// sessionExists asks the org's session API once whether org has session id.
func (b *Bridge) sessionExists(ctx context.Context, org config.DevinBridgeOrg, id string) bool {
	state, _ := b.checkSessionExists(ctx, org, id)
	return state == sessionExistsYes
}

// probeWebapp checks the webapp token without creating anything. Cached for probeCacheTTL.
func (b *Bridge) probeWebapp(ctx context.Context) (string, string) {
	status, errText, checkedAt := b.webapp.get()
	if status != webappStatusUnknown && !checkedAt.IsZero() && b.now().Sub(checkedAt) < probeCacheTTL {
		return status, errText
	}
	orgs := b.cfg().ActiveOrgs()
	token, _ := b.webappToken()
	if token == "" || len(orgs) == 0 {
		msg := "no webapp token (set devin-bridge.webapp-token or POST /v1/devin/refresh-token)"
		if len(orgs) == 0 {
			msg = "no orgs configured"
		}
		b.webapp.set(webappStatusUnavailable, msg, b.now())
		return webappStatusUnavailable, msg
	}
	org := orgs[0]
	url := b.cfg().EffectiveWebappBaseURL() + "/api/" + org.OrgID + "/limit-suspended-sessions"
	resp := b.call(ctx, http.MethodGet, url, b.webappHeaders(org, token), nil, 1)
	switch {
	case resp.ok():
		status, errText = webappStatusOK, ""
	case resp.Status == http.StatusUnauthorized || resp.Status == http.StatusForbidden:
		status, errText = webappStatusExpired, fmt.Sprintf("webapp token rejected (%d); POST /v1/devin/refresh-token or log in again", resp.Status)
	case resp.Status == http.StatusNotFound:
		status, errText = webappStatusDrift, "webapp probe endpoint returned 404; the internal API path may have changed"
	default:
		status, errText = webappStatusError, "webapp probe failed: "+resp.detail()
	}
	b.webapp.set(status, errText, b.now())
	return status, errText
}
