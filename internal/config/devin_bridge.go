package config

import (
	"strings"
	"time"
)

const (
	defaultDevinBridgeFailedTicketTTL   = 24 * time.Hour
	defaultDevinBridgeBaseURL           = "https://api.devin.ai"
	defaultDevinBridgeWebappBaseURL     = "https://app.devin.ai"
	defaultDevinBridgeCDPURL            = "http://localhost:29229"
	defaultDevinBridgeMaxSessionsPerOrg = 2
	defaultDevinBridgeMaxTicketAttempts = 5
	defaultDevinBridgeMaxQueued         = 50
	defaultDevinBridgeMaxTicketAge      = 24 * time.Hour
	defaultDevinBridgeMaxCreatesPerHour = 30
)

// DevinBridgeConfig exposes Devin sessions across several Devin organizations
// under /v1/devin, with per-org slot accounting and a persisted create queue.
// Sessions are created through the webapp endpoint (recorded as started from
// the browser); messages, status, listing and termination use the v1 API.
type DevinBridgeConfig struct {
	// Enabled turns the /v1/devin routes on.
	Enabled bool `yaml:"enabled" json:"enabled"`
	// BaseURL is the Devin v1 API base URL (default https://api.devin.ai).
	BaseURL string `yaml:"base-url,omitempty" json:"base-url,omitempty"`
	// WebappBaseURL is the Devin webapp base URL (default https://app.devin.ai).
	WebappBaseURL string `yaml:"webapp-base-url,omitempty" json:"webapp-base-url,omitempty"`
	// WebappToken is the browser auth1_ token used to create sessions. It is
	// only a seed: a token refreshed from Chrome is kept in the state file and
	// takes precedence.
	WebappToken string `yaml:"webapp-token,omitempty" json:"-"`
	// CDPURL is the Chrome DevTools HTTP endpoint the token refresh reads
	// localStorage["auth1_session"] from (default http://localhost:29229).
	// It is always reached directly, never through ProxyURL. Set to "none"
	// to skip CDP and use LocalStorageDir directly.
	CDPURL string `yaml:"cdp-url,omitempty" json:"cdp-url,omitempty"`
	// LocalStorageDir is a Chromium/Helium Local Storage leveldb directory
	// (e.g. ~/.config/net.imput.helium/Default/Local Storage/leveldb) used
	// to refresh auth1_session unattended without a DevTools port.
	LocalStorageDir string `yaml:"local-storage-dir,omitempty" json:"local-storage-dir,omitempty"`
	// FreeOnly enforces Free (powered by SWE-2.1) mode (devin_mode=free-for-teams)
	// on every session create, rejecting any billed mode and gating slots
	// against Devin's per-org Free slot counts.
	FreeOnly bool `yaml:"free-only,omitempty" json:"free-only,omitempty"`
	// WebappUserAgent pins the User-Agent of webapp calls. Empty means the
	// User-Agent of the Chrome at CDPURL, or else one built from the current
	// Chrome stable version; both are re-read daily.
	WebappUserAgent string `yaml:"webapp-user-agent,omitempty" json:"webapp-user-agent,omitempty"`
	// ProxyURL overrides requests.proxy-url for calls to Devin. "direct"
	// bypasses every proxy; empty uses requests.proxy-url.
	ProxyURL string `yaml:"proxy-url,omitempty" json:"proxy-url,omitempty"`
	// FailedTicketTTL is how long a failed queue ticket stays visible in
	// GET /v1/devin/queue before it is dropped (default 24h; negative keeps them).
	FailedTicketTTL time.Duration `yaml:"failed-ticket-ttl,omitempty" json:"failed-ticket-ttl,omitempty"`
	// MaxSessionsPerOrg is the default concurrent-session cap of each org (default 2).
	// Sessions waiting on user input (blocked) hold a slot.
	MaxSessionsPerOrg int `yaml:"max-sessions-per-org,omitempty" json:"max-sessions-per-org,omitempty"`
	// MaxTicketAttempts is how many create attempts a queued ticket gets before
	// it is marked failed (default 5).
	MaxTicketAttempts int `yaml:"max-ticket-attempts,omitempty" json:"max-ticket-attempts,omitempty"`
	// MaxQueued caps queued tickets; enqueueing beyond it returns 429 (default 50).
	MaxQueued int `yaml:"max-queued,omitempty" json:"max-queued,omitempty"`
	// MaxTicketAge fails a ticket that is still waiting for a slot after this
	// long, so a stale request never starts a session much later (default 24h;
	// negative waits forever).
	MaxTicketAge time.Duration `yaml:"max-ticket-age,omitempty" json:"max-ticket-age,omitempty"`
	// MaxCreatesPerHour caps session creates sent to Devin across all orgs in
	// any rolling hour, as a guard against a runaway client (default 30;
	// negative disables the cap).
	MaxCreatesPerHour int `yaml:"max-creates-per-hour,omitempty" json:"max-creates-per-hour,omitempty"`
	// StateFile stores the queue, the session-to-org map and the refreshed
	// webapp token. Empty means devin-bridge.json next to the config file.
	StateFile string `yaml:"state-file,omitempty" json:"state-file,omitempty"`
	// Orgs lists the Devin organizations and their API keys.
	Orgs []DevinBridgeOrg `yaml:"orgs,omitempty" json:"orgs,omitempty"`
}

// DevinBridgeOrg is one Devin organization the bridge can create sessions in.
type DevinBridgeOrg struct {
	// Name is the org slug (as in app.devin.ai/org/<name>); clients use it to pick the org.
	Name string `yaml:"name" json:"name"`
	// OrgID is the Devin organization id (org-...), sent as x-cog-org-id on webapp calls.
	OrgID string `yaml:"org-id" json:"org-id"`
	// APIKey is the org's Devin v1 API key (apk_user_* or apk_*).
	APIKey string `yaml:"api-key" json:"-"`
	// MaxSessions overrides MaxSessionsPerOrg for this org.
	MaxSessions int `yaml:"max-sessions,omitempty" json:"max-sessions,omitempty"`
}

// EffectiveBaseURL returns the Devin v1 API base URL without a trailing slash.
func (c DevinBridgeConfig) EffectiveBaseURL() string {
	return trimmedURLOr(c.BaseURL, defaultDevinBridgeBaseURL)
}

// EffectiveWebappBaseURL returns the Devin webapp base URL without a trailing slash.
func (c DevinBridgeConfig) EffectiveWebappBaseURL() string {
	return trimmedURLOr(c.WebappBaseURL, defaultDevinBridgeWebappBaseURL)
}

// EffectiveCDPURL returns the Chrome DevTools HTTP endpoint without a trailing slash.
func (c DevinBridgeConfig) EffectiveCDPURL() string {
	return trimmedURLOr(c.CDPURL, defaultDevinBridgeCDPURL)
}

func trimmedURLOr(value, fallback string) string {
	if v := strings.TrimRight(strings.TrimSpace(value), "/"); v != "" {
		return v
	}
	return fallback
}

// EffectiveProxyURL returns the proxy setting for Devin calls: the bridge's
// own proxy-url, else the global requests.proxy-url.
func (c DevinBridgeConfig) EffectiveProxyURL(global string) string {
	if v := strings.TrimSpace(c.ProxyURL); v != "" {
		return v
	}
	return strings.TrimSpace(global)
}

// EffectiveFailedTicketTTL returns how long failed tickets are kept; zero means forever.
func (c DevinBridgeConfig) EffectiveFailedTicketTTL() time.Duration {
	switch {
	case c.FailedTicketTTL < 0:
		return 0
	case c.FailedTicketTTL == 0:
		return defaultDevinBridgeFailedTicketTTL
	default:
		return c.FailedTicketTTL
	}
}

// EffectiveMaxQueued returns the queued-ticket cap.
func (c DevinBridgeConfig) EffectiveMaxQueued() int {
	if c.MaxQueued > 0 {
		return c.MaxQueued
	}
	return defaultDevinBridgeMaxQueued
}

// EffectiveMaxTicketAge returns how long a ticket may wait; zero means forever.
func (c DevinBridgeConfig) EffectiveMaxTicketAge() time.Duration {
	switch {
	case c.MaxTicketAge < 0:
		return 0
	case c.MaxTicketAge == 0:
		return defaultDevinBridgeMaxTicketAge
	default:
		return c.MaxTicketAge
	}
}

// EffectiveMaxCreatesPerHour returns the hourly create cap; zero means no cap.
func (c DevinBridgeConfig) EffectiveMaxCreatesPerHour() int {
	switch {
	case c.MaxCreatesPerHour < 0:
		return 0
	case c.MaxCreatesPerHour == 0:
		return defaultDevinBridgeMaxCreatesPerHour
	default:
		return c.MaxCreatesPerHour
	}
}

// EffectiveMaxTicketAttempts returns the queued-ticket attempt cap.
func (c DevinBridgeConfig) EffectiveMaxTicketAttempts() int {
	if c.MaxTicketAttempts > 0 {
		return c.MaxTicketAttempts
	}
	return defaultDevinBridgeMaxTicketAttempts
}

// SessionCap returns the concurrent-session cap of one org.
func (c DevinBridgeConfig) SessionCap(org DevinBridgeOrg) int {
	if org.MaxSessions > 0 {
		return org.MaxSessions
	}
	if c.MaxSessionsPerOrg > 0 {
		return c.MaxSessionsPerOrg
	}
	return defaultDevinBridgeMaxSessionsPerOrg
}

// ActiveOrgs returns the orgs that have a name, an org id and an API key, in
// config order, without duplicate names.
func (c DevinBridgeConfig) ActiveOrgs() []DevinBridgeOrg {
	out := make([]DevinBridgeOrg, 0, len(c.Orgs))
	seen := make(map[string]struct{}, len(c.Orgs))
	for _, org := range c.Orgs {
		org.Name = strings.TrimSpace(org.Name)
		org.OrgID = strings.TrimSpace(org.OrgID)
		org.APIKey = strings.TrimSpace(org.APIKey)
		if org.Name == "" || org.OrgID == "" || org.APIKey == "" {
			continue
		}
		if _, dup := seen[org.Name]; dup {
			continue
		}
		seen[org.Name] = struct{}{}
		out = append(out, org)
	}
	return out
}
