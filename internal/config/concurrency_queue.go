package config

import (
	"strings"
	"time"
)

const (
	defaultConcurrencyQueueInitialLimit  = 16
	defaultConcurrencyQueueMinLimit      = 1
	defaultConcurrencyQueueMaxLimit      = 64
	defaultConcurrencyQueueProbeBackoff  = 30 * time.Second
	defaultConcurrencyQueueMaxProbeWait  = 10 * time.Minute
	defaultConcurrencyQueueMaxRequeue    = 5 * time.Minute
	defaultConcurrencyQueueLeaseTTL      = 60 * time.Second
	defaultConcurrencyQueueCoordinatorUp = 2 * time.Second
)

// ConcurrencyQueueConfig controls the per-upstream adaptive concurrency queue.
// It is enabled by default: every upstream pool (credential, or credential and
// model when per-model is set) keeps at most its learned limit of requests in
// flight and queues the rest fairly across client sessions.
type ConcurrencyQueueConfig struct {
	// Enabled turns the queue on or off for every pool. Nil means on.
	Enabled *bool `yaml:"enabled,omitempty" json:"enabled,omitempty"`
	// InitialLimit is the starting limit of a pool with no learned value.
	InitialLimit int `yaml:"initial-limit,omitempty" json:"initial-limit,omitempty"`
	// MinLimit is the floor the limit never drops below.
	MinLimit int `yaml:"min-limit,omitempty" json:"min-limit,omitempty"`
	// MaxLimit is the ceiling the limit never probes above.
	MaxLimit int `yaml:"max-limit,omitempty" json:"max-limit,omitempty"`
	// ProbeBackoff is the wait after a decrease before the limit may probe upward
	// again. Repeated decreases double it up to MaxProbeBackoff.
	ProbeBackoff time.Duration `yaml:"probe-backoff,omitempty" json:"probe-backoff,omitempty"`
	// MaxProbeBackoff caps ProbeBackoff doubling.
	MaxProbeBackoff time.Duration `yaml:"max-probe-backoff,omitempty" json:"max-probe-backoff,omitempty"`
	// MaxRequeueWait bounds how long one request keeps being re-queued after
	// upstream concurrency errors before the error is returned to the client.
	MaxRequeueWait time.Duration `yaml:"max-requeue-wait,omitempty" json:"max-requeue-wait,omitempty"`
	// StateFile stores learned limits so they survive a restart. Empty means
	// concurrency-limits.json next to the config file.
	StateFile string `yaml:"state-file,omitempty" json:"state-file,omitempty"`
	// Providers holds per-provider overrides keyed by provider name.
	Providers map[string]ConcurrencyQueueProviderConfig `yaml:"providers,omitempty" json:"providers,omitempty"`
	// Coordinator makes this proxy take its slots from another proxy's queue so
	// two proxies sharing accounts never compete. It falls back to the local
	// queue whenever the coordinator cannot be reached.
	Coordinator ConcurrencyCoordinatorClientConfig `yaml:"coordinator,omitempty" json:"coordinator,omitempty"`
	// Serve makes this proxy hand out slots to peer proxies on a dedicated listener.
	Serve ConcurrencyCoordinatorServeConfig `yaml:"serve,omitempty" json:"serve,omitempty"`
}

// ConcurrencyQueueProviderConfig overrides queue settings for one provider.
type ConcurrencyQueueProviderConfig struct {
	Enabled      *bool `yaml:"enabled,omitempty" json:"enabled,omitempty"`
	InitialLimit int   `yaml:"initial-limit,omitempty" json:"initial-limit,omitempty"`
	MinLimit     int   `yaml:"min-limit,omitempty" json:"min-limit,omitempty"`
	MaxLimit     int   `yaml:"max-limit,omitempty" json:"max-limit,omitempty"`
	// PerModel keys pools by credential and model, for upstreams that limit per model.
	PerModel bool `yaml:"per-model,omitempty" json:"per-model,omitempty"`
	// SharedPool puts every credential of the provider into one named pool, for
	// upstreams that limit per user or per IP rather than per credential, and so
	// that two proxies whose credential IDs differ still share one queue.
	SharedPool string `yaml:"shared-pool,omitempty" json:"shared-pool,omitempty"`
}

// ConcurrencyCoordinatorClientConfig points at the proxy that owns shared queues.
type ConcurrencyCoordinatorClientConfig struct {
	// URL is the coordinator base URL, e.g. http://desktop:20129.
	URL string `yaml:"url,omitempty" json:"url,omitempty"`
	// Key is the bearer key the coordinator accepts.
	Key string `yaml:"key,omitempty" json:"-"`
	// Holder names this proxy in the coordinator's sessions and status (default: hostname).
	Holder string `yaml:"holder,omitempty" json:"holder,omitempty"`
	// Providers limits coordination to these providers; empty means every provider.
	Providers []string `yaml:"providers,omitempty" json:"providers,omitempty"`
	// ConnectTimeout bounds only the connection to the coordinator; a failed
	// connection falls back to the local queue at once.
	ConnectTimeout time.Duration `yaml:"connect-timeout,omitempty" json:"connect-timeout,omitempty"`
}

// ConcurrencyCoordinatorServeConfig exposes the lease endpoints to peer proxies.
type ConcurrencyCoordinatorServeConfig struct {
	// Listen is the address of the dedicated lease listener, e.g. 100.87.52.58:20129.
	Listen string `yaml:"listen,omitempty" json:"listen,omitempty"`
	// Keys are the bearer keys peers must present.
	Keys []string `yaml:"keys,omitempty" json:"-"`
	// LeaseTTL is how long a peer's slot survives without renewal.
	LeaseTTL time.Duration `yaml:"lease-ttl,omitempty" json:"lease-ttl,omitempty"`
}

// ConcurrencyPoolSettings is the effective setting set for one provider.
type ConcurrencyPoolSettings struct {
	Enabled      bool
	InitialLimit int
	MinLimit     int
	MaxLimit     int
	PerModel     bool
	SharedPool   string
}

// QueueEnabled reports whether the queue is on globally.
func (c ConcurrencyQueueConfig) QueueEnabled() bool {
	return c.Enabled == nil || *c.Enabled
}

// PoolSettings resolves the effective settings for provider.
func (c ConcurrencyQueueConfig) PoolSettings(provider string) ConcurrencyPoolSettings {
	settings := ConcurrencyPoolSettings{
		Enabled:      c.QueueEnabled(),
		InitialLimit: positiveOr(c.InitialLimit, defaultConcurrencyQueueInitialLimit),
		MinLimit:     positiveOr(c.MinLimit, defaultConcurrencyQueueMinLimit),
		MaxLimit:     positiveOr(c.MaxLimit, defaultConcurrencyQueueMaxLimit),
	}
	if override, ok := c.providerOverride(provider); ok {
		if override.Enabled != nil {
			settings.Enabled = settings.Enabled && *override.Enabled
		}
		settings.InitialLimit = positiveOr(override.InitialLimit, settings.InitialLimit)
		settings.MinLimit = positiveOr(override.MinLimit, settings.MinLimit)
		settings.MaxLimit = positiveOr(override.MaxLimit, settings.MaxLimit)
		settings.PerModel = override.PerModel
		settings.SharedPool = strings.TrimSpace(override.SharedPool)
	}
	if settings.MaxLimit < settings.MinLimit {
		settings.MaxLimit = settings.MinLimit
	}
	settings.InitialLimit = min(max(settings.InitialLimit, settings.MinLimit), settings.MaxLimit)
	return settings
}

func (c ConcurrencyQueueConfig) providerOverride(provider string) (ConcurrencyQueueProviderConfig, bool) {
	provider = strings.ToLower(strings.TrimSpace(provider))
	for name, override := range c.Providers {
		if strings.ToLower(strings.TrimSpace(name)) == provider {
			return override, true
		}
	}
	return ConcurrencyQueueProviderConfig{}, false
}

// EffectiveProbeBackoff returns the base probe backoff.
func (c ConcurrencyQueueConfig) EffectiveProbeBackoff() time.Duration {
	return positiveDurationOr(c.ProbeBackoff, defaultConcurrencyQueueProbeBackoff)
}

// EffectiveMaxProbeBackoff returns the probe backoff ceiling.
func (c ConcurrencyQueueConfig) EffectiveMaxProbeBackoff() time.Duration {
	return max(positiveDurationOr(c.MaxProbeBackoff, defaultConcurrencyQueueMaxProbeWait), c.EffectiveProbeBackoff())
}

// EffectiveMaxRequeueWait returns the re-queue budget of one request.
func (c ConcurrencyQueueConfig) EffectiveMaxRequeueWait() time.Duration {
	return positiveDurationOr(c.MaxRequeueWait, defaultConcurrencyQueueMaxRequeue)
}

// EffectiveLeaseTTL returns the peer lease TTL.
func (c ConcurrencyCoordinatorServeConfig) EffectiveLeaseTTL() time.Duration {
	return positiveDurationOr(c.LeaseTTL, defaultConcurrencyQueueLeaseTTL)
}

// EffectiveConnectTimeout returns the coordinator connect timeout.
func (c ConcurrencyCoordinatorClientConfig) EffectiveConnectTimeout() time.Duration {
	return positiveDurationOr(c.ConnectTimeout, defaultConcurrencyQueueCoordinatorUp)
}

// Coordinates reports whether provider's pools are taken from the coordinator.
func (c ConcurrencyCoordinatorClientConfig) Coordinates(provider string) bool {
	if strings.TrimSpace(c.URL) == "" {
		return false
	}
	if len(c.Providers) == 0 {
		return true
	}
	provider = strings.ToLower(strings.TrimSpace(provider))
	for _, name := range c.Providers {
		if strings.ToLower(strings.TrimSpace(name)) == provider {
			return true
		}
	}
	return false
}

func positiveOr(value, fallback int) int {
	if value > 0 {
		return value
	}
	return fallback
}

func positiveDurationOr(value, fallback time.Duration) time.Duration {
	if value > 0 {
		return value
	}
	return fallback
}
