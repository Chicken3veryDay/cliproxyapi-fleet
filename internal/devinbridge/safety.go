package devinbridge

import (
	"context"
	"fmt"
	"math"
	"net"
	"net/http"
	"net/url"
	"sort"
	"strings"
	"time"

	"github.com/MoeForge/moego/ojson"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/config"
)

const (
	maxTitleChars       = 300
	maxIDChars          = 200
	maxTags             = 20
	maxTagChars         = 64
	maxListItems        = 50
	maxAdditionalArgs   = 32
	maxTokenChars       = 64
	maxArgStringChars   = 1000
	maxSecrets          = 20
	maxSecretBytes      = 8 << 10
	maxDevicesBytes     = 2 << 10
	maxRepoEntryBytes   = 2 << 10
	maxFreeformBytes    = 16 << 10
	maxFreeformDepth    = 8
	defaultListCacheTTL = 3 * time.Second
)

// freeformKeys are webapp fields whose inner shape Devin defines; they are
// passed through within size and nesting limits.
var freeformKeys = []string{"devin_app", "app_sharing", "parent_context", "rich_content"}

var (
	planningModes    = map[string]bool{"automatic": true, "interactive": true, "disabled": true}
	reasoningEfforts = map[string]bool{"minimal": true, "low": true, "medium": true, "high": true, "xhigh": true, "max": true}

	createControlKeys = []string{"prompt", "org", "queue", "wait", "wait_timeout", "reasoning_effort", "session_id"}
	idKeys            = []string{"snapshot_id", "playbook_id", "skill_ref", "environment_id", "budget_id", "secure_mode_profile_id", "automation_id", "slack_channel_id", "slack_team_id"}
	boolKeys          = []string{"detached", "unlisted", "platform_explicitly_set"}
)

func allowedCreateKeys() map[string]bool {
	allowed := map[string]bool{"additional_args": true}
	for _, group := range [][]string{createControlKeys, webappArgKeys, webappBodyKeys} {
		for _, k := range group {
			allowed[k] = true
		}
	}
	return allowed
}

func badRequest(format string, args ...any) *apiError {
	return newAPIError(http.StatusBadRequest, fmt.Sprintf(format, args...))
}

// validateCreateRequest rejects create requests Devin would not accept or
// that look wrong, before anything is queued or sent: unknown fields, wrong
// types, out-of-range values and oversized lists.
func validateCreateRequest(request []byte) *apiError {
	req := ojson.ParseBytes(request)
	if !req.IsObject() {
		return badRequest("body must be a JSON object")
	}
	allowed := allowedCreateKeys()
	var unknown []string
	req.ForEach(func(k, _ ojson.Result) bool {
		if !allowed[k.String()] {
			unknown = append(unknown, k.String())
		}
		return true
	})
	if len(unknown) > 0 {
		sort.Strings(unknown)
		return badRequest("unknown field(s): %s", strings.Join(unknown, ", "))
	}
	for _, key := range []string{"queue", "wait"} {
		if errBool := checkOptionalBool(req, key); errBool != nil {
			return errBool
		}
	}
	if v := req.Get("wait_timeout"); v.Exists() && v.Type != ojson.Null {
		f := v.Float()
		if v.Type != ojson.Number || f != math.Trunc(f) || f < 1 || f > maxWaitTimeout.Seconds() {
			return badRequest("wait_timeout must be a whole number of seconds from 1 to %d", int(maxWaitTimeout.Seconds()))
		}
	}
	if v := req.Get("reasoning_effort"); v.Exists() && v.Type != ojson.Null {
		if v.Type != ojson.String || !reasoningEfforts[strings.ToLower(strings.TrimSpace(v.String()))] {
			return badRequest("reasoning_effort must be one of minimal, low, medium, high, xhigh, max")
		}
	}
	if v := req.Get("session_id"); v.Exists() && v.Type != ojson.Null {
		if v.Type != ojson.String || !validSessionID(strings.TrimSpace(v.String())) {
			return badRequest("session_id must be a valid Devin session id")
		}
	}
	if errArgs := checkArgValues(req, "", true); errArgs != nil {
		return errArgs
	}
	if v := req.Get("title"); v.Exists() && v.Type != ojson.Null {
		if errTitle := checkText(v, "title", maxTitleChars); errTitle != nil {
			return errTitle
		}
	}
	for _, key := range idKeys {
		if v := req.Get(key); v.Exists() && v.Type != ojson.Null {
			if errID := checkText(v, key, maxIDChars); errID != nil {
				return errID
			}
		}
	}
	for _, key := range boolKeys {
		if errBool := checkOptionalBool(req, key); errBool != nil {
			return errBool
		}
	}
	if v := req.Get("tags"); v.Exists() && v.Type != ojson.Null {
		if !v.IsArray() || len(v.Array()) > maxTags {
			return badRequest("tags must be a list of at most %d strings", maxTags)
		}
		for _, tag := range v.Array() {
			if errTag := checkText(tag, "each tag", maxTagChars); errTag != nil {
				return errTag
			}
		}
	}
	if v := req.Get("repos"); v.Exists() && v.Type != ojson.Null {
		if !v.IsArray() || len(v.Array()) > maxListItems {
			return badRequest("repos must be a list of at most %d items", maxListItems)
		}
		for _, repo := range v.Array() {
			switch {
			case repo.Type == ojson.String:
				if errRepo := checkText(repo, "each repo", maxIDChars); errRepo != nil {
					return errRepo
				}
			case repo.IsObject():
				if len(repo.Raw) > maxRepoEntryBytes || depth(repo) > 3 {
					return badRequest("each repo object must be at most %d bytes", maxRepoEntryBytes)
				}
			default:
				return badRequest("each repo must be a string or an object")
			}
		}
	}
	if v := req.Get("board_ticket_ids"); v.Exists() && v.Type != ojson.Null {
		if !v.IsArray() || len(v.Array()) > maxListItems {
			return badRequest("board_ticket_ids must be a list of at most %d strings", maxListItems)
		}
		for _, id := range v.Array() {
			if errID := checkText(id, "each board_ticket_id", maxIDChars); errID != nil {
				return errID
			}
		}
	}
	if v := req.Get("session_secrets"); v.Exists() && v.Type != ojson.Null {
		if !v.IsArray() || len(v.Array()) > maxSecrets {
			return badRequest("session_secrets must be a list of at most %d objects", maxSecrets)
		}
		for _, secret := range v.Array() {
			if !secret.IsObject() || len(secret.Raw) > maxSecretBytes {
				return badRequest("each session secret must be an object of at most %d bytes", maxSecretBytes)
			}
			var errSecret *apiError
			secret.ForEach(func(k, val ojson.Result) bool {
				if !isToken(k.String(), false) || (val.Type != ojson.String && val.Type != ojson.True && val.Type != ojson.False && val.Type != ojson.Null) {
					errSecret = badRequest("session secret fields must be names with string or boolean values")
					return false
				}
				return true
			})
			if errSecret != nil {
				return errSecret
			}
		}
	}
	if v := req.Get("devices"); v.Exists() && v.Type != ojson.Null && (!v.IsObject() || len(v.Raw) > maxDevicesBytes || depth(v) > 4) {
		return badRequest("devices must be an object of at most %d bytes", maxDevicesBytes)
	}
	for _, key := range freeformKeys {
		v := req.Get(key)
		if !v.Exists() || v.Type == ojson.Null {
			continue
		}
		if v.Type == ojson.Number {
			return badRequest("%s must be an object, list, string or boolean", key)
		}
		if len(v.Raw) > maxFreeformBytes || depth(v) > maxFreeformDepth {
			return badRequest("%s must be at most %d bytes and %d levels deep", key, maxFreeformBytes, maxFreeformDepth)
		}
	}
	if args := req.Get("additional_args"); args.Exists() && args.Type != ojson.Null {
		if !args.IsObject() {
			return badRequest("additional_args must be an object")
		}
		count := 0
		var errKey *apiError
		args.ForEach(func(k, val ojson.Result) bool {
			count++
			if !isToken(k.String(), false) {
				errKey = badRequest("additional_args key %q is not a valid name", k.String())
				return false
			}
			switch val.Type {
			case ojson.String:
				errKey = checkText(val, "additional_args."+k.String(), maxArgStringChars)
			case ojson.Number, ojson.True, ojson.False, ojson.Null:
			default:
				errKey = badRequest("additional_args.%s must be a string, number, boolean or null", k.String())
			}
			return errKey == nil
		})
		if errKey != nil {
			return errKey
		}
		if count > maxAdditionalArgs {
			return badRequest("additional_args has more than %d keys", maxAdditionalArgs)
		}
		if errArgs := checkArgValues(args, "additional_args.", false); errArgs != nil {
			return errArgs
		}
	}
	return nil
}

// depth returns how deeply objects and lists nest inside v (1 for a scalar).
func depth(v ojson.Result) int {
	if !v.IsObject() && !v.IsArray() {
		return 1
	}
	deepest := 0
	v.ForEach(func(_, child ojson.Result) bool {
		if d := depth(child); d > deepest {
			deepest = d
		}
		return deepest <= maxFreeformDepth
	})
	return deepest + 1
}

// checkArgValues validates devin_mode, planning_mode and planner_type.
func checkArgValues(obj ojson.Result, prefix string, requireString bool) *apiError {
	for _, key := range webappArgKeys {
		v := obj.Get(key)
		if !v.Exists() || (!requireString && v.Type == ojson.Null) {
			continue
		}
		name := prefix + key
		if v.Type != ojson.String || strings.TrimSpace(v.String()) == "" {
			return badRequest("%s must be a non-empty string", name)
		}
		if key == "planning_mode" {
			if !planningModes[v.String()] {
				return badRequest("%s must be automatic, interactive or disabled", name)
			}
			continue
		}
		if !isToken(v.String(), true) {
			return badRequest("%s %q is not a valid mode name", name, v.String())
		}
	}
	return nil
}

func checkOptionalBool(obj ojson.Result, key string) *apiError {
	v := obj.Get(key)
	if v.Exists() && v.Type != ojson.Null && v.Type != ojson.True && v.Type != ojson.False {
		return badRequest("%s must be true or false", key)
	}
	return nil
}

func checkText(v ojson.Result, name string, maxChars int) *apiError {
	if v.Type != ojson.String {
		return badRequest("%s must be a string", name)
	}
	s := v.String()
	if strings.TrimSpace(s) == "" || len([]rune(s)) > maxChars {
		return badRequest("%s must be 1 to %d characters", name, maxChars)
	}
	for _, r := range s {
		if r < 0x20 || r == 0x7f {
			return badRequest("%s contains control characters", name)
		}
	}
	return nil
}

// isToken accepts lowercase names like "swe-2-high" or "bypass_approval".
func isToken(s string, allowDot bool) bool {
	if s == "" || len(s) > maxTokenChars {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		switch {
		case c >= 'a' && c <= 'z', c >= '0' && c <= '9':
		case (c == '-' || c == '_' || (allowDot && c == '.')) && i > 0:
		default:
			return false
		}
	}
	return true
}

// isLoopbackHost reports whether host (without port) is localhost or a loopback IP.
func isLoopbackHost(host string) bool {
	if strings.EqualFold(host, "localhost") {
		return true
	}
	ip := net.ParseIP(host)
	return ip != nil && ip.IsLoopback()
}

// checkSecureEndpoint refuses to send credentials anywhere but https, except
// to the local machine.
func checkSecureEndpoint(raw string) error {
	u, errParse := url.Parse(raw)
	if errParse != nil || u.Host == "" {
		return fmt.Errorf("invalid upstream URL %q", raw)
	}
	if u.Scheme == "https" || (u.Scheme == "http" && isLoopbackHost(u.Hostname())) {
		return nil
	}
	return fmt.Errorf("refusing to send credentials to %s://%s: Devin URLs must use https", u.Scheme, u.Host)
}

// checkCDPURL accepts only a local Chrome DevTools endpoint: DevTools gives
// full control of the browser and the token must not cross the network.
func checkCDPURL(raw string) (*url.URL, error) {
	u, errParse := url.Parse(raw)
	if errParse != nil || u.Host == "" || u.Scheme != "http" {
		return nil, fmt.Errorf("cdp-url %q must be http://<loopback host>:<port>", raw)
	}
	if !isLoopbackHost(u.Hostname()) {
		return nil, fmt.Errorf("cdp-url %q must point at this machine (localhost); use an ssh tunnel for a remote Chrome", raw)
	}
	return u, nil
}

// createBudget refuses creates beyond max-creates-per-hour in any rolling
// hour. The count is kept in the state file, so a restart does not reset it.
// The caller holds createMu.
func (b *Bridge) createBudget() *apiError {
	limit := b.cfg().EffectiveMaxCreatesPerHour()
	if limit <= 0 {
		return nil
	}
	recent := b.store.recentCreates(b.now().Add(-time.Hour))
	if len(recent) >= limit {
		wait := recent[0].Add(time.Hour).Sub(b.now()).Round(time.Second)
		e := newAPIError(http.StatusTooManyRequests, fmt.Sprintf("create limit reached: %d sessions in the last hour (max-creates-per-hour); next slot in %s", len(recent), wait))
		e.RetryAfter = wait
		return e
	}
	return nil
}

// spendCreate records a create sent to Devin. The caller holds createMu.
func (b *Bridge) spendCreate() {
	now := b.now()
	b.store.recordCreate(now, now.Add(-time.Hour))
}

type cachedList struct {
	at       time.Time
	sessions []ojson.Result
}

type cachedFreeSlots struct {
	at          time.Time
	active      int
	limit       int
	eligible    bool
	listed      map[string]struct{}
	unsupported bool
}

// cachedOrgSessions serves an org's session list from a short cache so
// clients polling /orgs or /sessions do not turn into a call to Devin each.
func (b *Bridge) cachedOrgSessions(ctx context.Context, org config.DevinBridgeOrg) ([]ojson.Result, error) {
	if b.listCacheTTL > 0 {
		b.listMu.Lock()
		entry, ok := b.listCache[org.Name]
		b.listMu.Unlock()
		if ok && b.now().Sub(entry.at) < b.listCacheTTL {
			return entry.sessions, nil
		}
	}
	sessions, errList := b.listOrgSessions(ctx, org)
	if errList != nil {
		return nil, errList
	}
	if b.listCacheTTL > 0 {
		b.listMu.Lock()
		b.listCache[org.Name] = cachedList{at: b.now(), sessions: sessions}
		b.listMu.Unlock()
	}
	return sessions, nil
}

func (b *Bridge) invalidateList(org string) {
	b.listMu.Lock()
	delete(b.listCache, org)
	delete(b.freeSlotCache, org)
	b.listMu.Unlock()
}
