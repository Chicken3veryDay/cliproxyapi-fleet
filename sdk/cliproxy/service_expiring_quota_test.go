package cliproxy

import (
	"testing"
	"time"

	internalconfig "github.com/router-for-me/CLIProxyAPI/v8/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v8/sdk/config"
)

func TestRoutingStateRebindExpiringWithin(t *testing.T) {
	state := func(value string, affinity bool) routingRuntimeState {
		return normalizedRoutingRuntimeState(&config.Config{Routing: internalconfig.RoutingConfig{
			SessionAffinity: affinity, SessionAffinityRebindExpiringWithin: value,
		}})
	}
	for _, tt := range []struct {
		value    string
		affinity bool
		want     time.Duration
	}{{" 24h ", true, 24 * time.Hour}, {"", true, 0}, {"-1h", true, 0}, {"soon", true, 0}, {"24h", false, 0}} {
		if got := state(tt.value, tt.affinity).sessionAffinityRebindExpiringWithin; got != tt.want {
			t.Errorf("%q (affinity %v) = %v, want %v", tt.value, tt.affinity, got, tt.want)
		}
	}
	if state("24h", true).equal(state("", true)) {
		t.Error("changing the setting must rebuild the selector")
	}
}
