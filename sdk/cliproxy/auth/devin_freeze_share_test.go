package auth

import (
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/google/uuid"
	internalconfig "github.com/router-for-me/CLIProxyAPI/v8/internal/config"
)

// twoDevinHubs returns a coordinator hub and a peer hub that takes its slots
// from it, each with one login of the same Devin user.
func twoDevinHubs(t *testing.T) (coordinator, peer *Manager, coordinatorLogin, peerLogin string) {
	t.Helper()
	coordinator = newDevinFreeLimitTestManager(t)
	peer = NewManager(nil, nil, nil)
	peer.RegisterExecutor(&devinFreeLimitExecutor{})
	userID := "user-" + uuid.NewString()
	coordinatorLogin = userID + "-org-a"
	peerLogin = userID + "-org-b"
	registerDevinTestLogin(t, coordinator, coordinatorLogin, userID, nil)
	registerDevinTestLogin(t, peer, peerLogin, userID, nil)

	leases := httptest.NewServer(coordinator.ConcurrencyLeaseHandler([]string{"peer-key"}))
	t.Cleanup(leases.Close)
	peer.concurrency.apply(internalconfig.ConcurrencyQueueConfig{
		Coordinator: internalconfig.ConcurrencyCoordinatorClientConfig{URL: leases.URL, Key: "peer-key", Holder: "desktop"},
	})
	t.Cleanup(func() { peer.concurrency.apply(internalconfig.ConcurrencyQueueConfig{}) })
	return coordinator, peer, coordinatorLogin, peerLogin
}

func waitDevinCooled(t *testing.T, m *Manager, login string, sync func()) time.Time {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for {
		if until := devinModelCooledUntil(t, m, login, "devin/swe-2-1"); !until.IsZero() {
			return until
		}
		if time.Now().After(deadline) {
			t.Fatalf("login %s was never cooled by the other hub's refusal", login)
		}
		if sync != nil {
			sync()
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// A free-model refusal seen by the peer hub holds the same Devin user on the
// coordinator hub until the same reset, without the coordinator being refused.
func TestDevinFreeLimitFromPeerHubCoolsCoordinatorLogins(t *testing.T) {
	coordinator, peer, coordinatorLogin, peerLogin := twoDevinHubs(t)

	markDevinFreeLimitRefusal(peer, peerLogin)
	want := devinModelCooledUntil(t, peer, peerLogin, "devin/swe-2-1")
	if want.IsZero() {
		t.Fatal("the refused peer login was not cooled")
	}
	got := waitDevinCooled(t, coordinator, coordinatorLogin, nil)
	if !got.Equal(want) {
		t.Fatalf("coordinator login cooled until %s, want the refusal's reset %s", got, want)
	}
}

// A refusal seen by the coordinator hub reaches the peer on its next exchange
// with the coordinator.
func TestDevinFreeLimitFromCoordinatorHubCoolsPeerLogins(t *testing.T) {
	coordinator, peer, coordinatorLogin, peerLogin := twoDevinHubs(t)

	markDevinFreeLimitRefusal(coordinator, coordinatorLogin)
	want := devinModelCooledUntil(t, coordinator, coordinatorLogin, "devin/swe-2-1")
	_, remote := peer.concurrency.settings()
	got := waitDevinCooled(t, peer, peerLogin, remote.renewOnce)
	if !got.Equal(want) {
		t.Fatalf("peer login cooled until %s, want the refusal's reset %s", got, want)
	}
}

// A user named with surrounding spaces by a peer is the same user.
func TestDevinFreezeBookTrimsUser(t *testing.T) {
	var book devinFreezeBook
	now := time.Now()
	until := now.Add(time.Minute)
	if !book.note(DevinFreeze{User: " user-a ", Until: until}, now) {
		t.Fatal("first freeze was not recorded")
	}
	if book.note(DevinFreeze{User: "user-a", Until: until}, now) {
		t.Fatal("the same user and reset counted as new")
	}
	active := book.active(now)
	if len(active) != 1 || active[0].User != "user-a" {
		t.Fatalf("active freezes = %+v, want one for user-a", active)
	}
}

// Closing the client ends a renew stuck on a coordinator that does not answer,
// instead of waiting out the control budget.
func TestCoordinatorRenewEndsOnClose(t *testing.T) {
	release := make(chan struct{})
	hung := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case <-release:
		case <-r.Context().Done():
		}
	}))
	t.Cleanup(func() { close(release); hung.Close() })
	c := &concurrencyCoordinatorClient{
		base:   hung.URL,
		client: &http.Client{},
		leases: map[string]*remoteSlotLease{"lease-1": nil},
		stop:   make(chan struct{}),
		kick:   make(chan struct{}, 1),
	}
	done := make(chan struct{})
	go func() {
		c.renewOnce()
		close(done)
	}()
	c.close()
	select {
	case <-done:
	case <-time.After(coordinatorControlBudget / 2):
		t.Fatal("renew kept running after the client was closed")
	}
}
