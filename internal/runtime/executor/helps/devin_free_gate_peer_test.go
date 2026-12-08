package helps

import (
	"context"
	"testing"
	"time"

	cliproxyauth "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/auth"
)

// A refusal reported by the other hub holds this hub's calls for the user
// until the reset, then lets one probe out, as a local refusal does.
func TestDevinFreeGate_PeerFreezeHoldsUntilReset(t *testing.T) {
	clock := newFakeGateClock()
	gate := newDevinFreeGate(clock.Now, clock.At)
	gate.freezeFromPeer("user-a", clock.Now().Add(5*time.Minute))

	held := startAcquire(context.Background(), gate, "user-a")
	waitHeld(t, gate, "user-a", 1)
	mustAdmit(t, startAcquire(context.Background(), gate, "user-b")).Finish(nil)

	clock.advance(5 * time.Minute)
	probe := mustAdmit(t, held)
	second := startAcquire(context.Background(), gate, "user-a")
	waitHeld(t, gate, "user-a", 1)
	probe.Accepted()
	probe.Finish(nil)
	clock.advance(devinFreePaceStart) // fragile-period spacing
	mustAdmit(t, second).Finish(nil)
}

// A peer freeze that ends sooner than the one in place does not shorten it.
func TestDevinFreeGate_PeerFreezeNeverShortens(t *testing.T) {
	clock := newFakeGateClock()
	gate := newDevinFreeGate(clock.Now, clock.At)
	gate.freezeFromPeer("user-a", clock.Now().Add(10*time.Minute))
	gate.freezeFromPeer("user-a", clock.Now().Add(time.Minute))

	held := startAcquire(context.Background(), gate, "user-a")
	waitHeld(t, gate, "user-a", 1)
	clock.advance(2 * time.Minute)
	mustStillHeld(t, held)
	clock.advance(8 * time.Minute)
	mustAdmit(t, held)
}

// The hook the executor registers with the auth manager freezes the shared gate.
func TestDevinFreeGate_PeerFreezeHookFreezesDefaultGate(t *testing.T) {
	prev := defaultDevinFreeGate
	clock := newFakeGateClock()
	defaultDevinFreeGate = newDevinFreeGate(clock.Now, clock.At)
	t.Cleanup(func() { defaultDevinFreeGate = prev })

	freezeDevinFreeGateFromPeer(cliproxyauth.DevinFreeze{User: "user-a", Until: clock.Now().Add(time.Minute)})
	held := startAcquire(context.Background(), defaultDevinFreeGate, "user-a")
	waitHeld(t, defaultDevinFreeGate, "user-a", 1)
	clock.advance(time.Minute)
	mustAdmit(t, held)
}
