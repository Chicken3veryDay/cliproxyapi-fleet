package auth

import (
	"context"
	"net/http"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/registry"
	cliproxyexecutor "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/executor"
)

const devinFreeLimitTestMessage = "devin upstream error (resource_exhausted): Reached free model rate limit. Upgrade to Max for higher limits, or switch to a different model. Your limit will reset in 37 minutes (at 08:01 UTC)."

// devinFreeLimitExecutor refuses every swe-* model for the limited Devin user
// with the free-model rate limit and serves everything else.
type devinFreeLimitExecutor struct {
	limitedUser string

	mu    sync.Mutex
	calls []string
}

func (e *devinFreeLimitExecutor) Identifier() string { return "devin" }

func (e *devinFreeLimitExecutor) refusal(auth *Auth, model string) error {
	e.mu.Lock()
	e.calls = append(e.calls, auth.ID+" "+model)
	e.mu.Unlock()
	if devinUserID(auth) == e.limitedUser && isDevinFreeSWEModel(model) {
		return &retryAfterStatusError{status: http.StatusTooManyRequests, message: devinFreeLimitTestMessage, retryAfter: 37 * time.Minute}
	}
	return nil
}

func (e *devinFreeLimitExecutor) Execute(_ context.Context, auth *Auth, req cliproxyexecutor.Request, _ cliproxyexecutor.Options) (cliproxyexecutor.Response, error) {
	if err := e.refusal(auth, req.Model); err != nil {
		return cliproxyexecutor.Response{}, err
	}
	return cliproxyexecutor.Response{Payload: []byte(auth.ID)}, nil
}

func (e *devinFreeLimitExecutor) ExecuteStream(_ context.Context, auth *Auth, req cliproxyexecutor.Request, _ cliproxyexecutor.Options) (*cliproxyexecutor.StreamResult, error) {
	if err := e.refusal(auth, req.Model); err != nil {
		return nil, err
	}
	ch := make(chan cliproxyexecutor.StreamChunk, 1)
	ch <- cliproxyexecutor.StreamChunk{Payload: []byte(auth.ID)}
	close(ch)
	return &cliproxyexecutor.StreamResult{Chunks: ch}, nil
}

func (e *devinFreeLimitExecutor) Refresh(_ context.Context, auth *Auth) (*Auth, error) {
	return auth, nil
}

func (e *devinFreeLimitExecutor) CountTokens(_ context.Context, auth *Auth, _ cliproxyexecutor.Request, _ cliproxyexecutor.Options) (cliproxyexecutor.Response, error) {
	return cliproxyexecutor.Response{Payload: []byte(auth.ID)}, nil
}

func (e *devinFreeLimitExecutor) HttpRequest(context.Context, *Auth, *http.Request) (*http.Response, error) {
	return nil, nil
}

func (e *devinFreeLimitExecutor) callCount() int {
	e.mu.Lock()
	defer e.mu.Unlock()
	return len(e.calls)
}

// A Devin free-model rate limit is one window per Devin user, shared by every
// SWE model and every login (org) of that user. One refusal must cool all of
// them until the stated reset, so the hub answers locally with the reset text
// instead of spending a refused upstream call per login and per SWE model.
func TestDevinFreeModelRateLimitCoolsEverySWEModelOfTheUser(t *testing.T) {
	prev := quotaCooldownDisabled.Load()
	quotaCooldownDisabled.Store(false)
	t.Cleanup(func() { quotaCooldownDisabled.Store(prev) })

	const limitedUser = "user-limited"
	m := NewManager(nil, nil, nil)
	executor := &devinFreeLimitExecutor{limitedUser: limitedUser}
	m.RegisterExecutor(executor)

	reg := registry.GetGlobalRegistry()
	base := uuid.NewString()
	userModels := []*registry.ModelInfo{{ID: "devin/swe-2-1"}, {ID: "devin/swe-2-flash"}, {ID: "devin/claude-opus-5-5"}}
	var logins []string
	for _, org := range []string{"org-a", "org-b", "org-c"} {
		id := base + "-" + org
		logins = append(logins, id)
		auth := &Auth{ID: id, Provider: "devin", Status: StatusActive, Attributes: map[string]string{"user_id": limitedUser}}
		if org == "org-c" {
			// Logins loaded from auth files carry user_id only in metadata.
			auth.Attributes = nil
			auth.Metadata = map[string]any{"type": "devin", "user_id": limitedUser}
		}
		if _, err := m.Register(context.Background(), auth); err != nil {
			t.Fatalf("register %s: %v", id, err)
		}
		reg.RegisterClient(id, "devin", userModels)
		t.Cleanup(func() { reg.UnregisterClient(id) })
	}
	otherID := base + "-other-user"
	other := &Auth{ID: otherID, Provider: "devin", Status: StatusActive, Attributes: map[string]string{"user_id": "user-other"}}
	if _, err := m.Register(context.Background(), other); err != nil {
		t.Fatalf("register other user: %v", err)
	}
	reg.RegisterClient(otherID, "devin", []*registry.ModelInfo{{ID: "devin/swe-2-lightning"}})
	t.Cleanup(func() { reg.UnregisterClient(otherID) })

	ctx := context.Background()
	requireResetText := func(label string, err error) {
		t.Helper()
		if err == nil {
			t.Fatalf("%s: expected an error, got success", label)
		}
		if got := statusCodeFromError(err); got != http.StatusTooManyRequests {
			t.Fatalf("%s: status = %d, want 429 (err=%v)", label, got, err)
		}
		if !strings.Contains(err.Error(), "Your limit will reset in 37 minutes (at 08:01 UTC)") {
			t.Fatalf("%s: client error lost Devin's reset text: %v", label, err)
		}
	}

	_, errFirst := m.Execute(ctx, []string{"devin"}, cliproxyexecutor.Request{Model: "devin/swe-2-1"}, cliproxyexecutor.Options{})
	requireResetText("first swe-2-1 request", errFirst)
	if got := executor.callCount(); got != 1 {
		t.Fatalf("upstream calls after the first refusal = %d, want 1 (the other logins share the user's window)", got)
	}

	_, errFlash := m.Execute(ctx, []string{"devin"}, cliproxyexecutor.Request{Model: "devin/swe-2-flash"}, cliproxyexecutor.Options{})
	requireResetText("swe-2-flash request", errFlash)
	t.Logf("client error for swe-2-flash: %v", errFlash)
	_, errStream := m.ExecuteStream(ctx, []string{"devin"}, cliproxyexecutor.Request{Model: "devin/swe-2-1"}, cliproxyexecutor.Options{Stream: true})
	requireResetText("swe-2-1 stream", errStream)
	if got := executor.callCount(); got != 1 {
		t.Fatalf("upstream calls after the user was cooled = %d, want 1", got)
	}

	for _, id := range logins {
		stored, ok := m.GetByID(id)
		if !ok {
			t.Fatalf("auth %s missing", id)
		}
		for _, model := range []string{"devin/swe-2-1", "devin/swe-2-flash"} {
			state := stored.ModelStates[model]
			if state == nil || state.NextRetryAfter.Before(time.Now().Add(36*time.Minute)) {
				t.Fatalf("%s %s not cooled until the stated reset: %+v", id, model, state)
			}
		}
	}

	// Metered Devin models are outside the free-model window and still serve.
	if _, err := m.Execute(ctx, []string{"devin"}, cliproxyexecutor.Request{Model: "devin/claude-opus-5-5"}, cliproxyexecutor.Options{}); err != nil {
		t.Fatalf("metered model on the limited user must still serve: %v", err)
	}
	// Another Devin user has its own window.
	if _, err := m.Execute(ctx, []string{"devin"}, cliproxyexecutor.Request{Model: "devin/swe-2-lightning"}, cliproxyexecutor.Options{}); err != nil {
		t.Fatalf("another Devin user must still serve: %v", err)
	}
}

var devinFreeLimitTestModels = []*registry.ModelInfo{{ID: "devin/swe-2-1"}, {ID: "devin/swe-2-flash"}, {ID: "devin/claude-opus-5-5"}}

func newDevinFreeLimitTestManager(t *testing.T) *Manager {
	t.Helper()
	prev := quotaCooldownDisabled.Load()
	quotaCooldownDisabled.Store(false)
	t.Cleanup(func() { quotaCooldownDisabled.Store(prev) })
	m := NewManager(nil, nil, nil)
	m.RegisterExecutor(&devinFreeLimitExecutor{})
	return m
}

func registerDevinTestLogin(t *testing.T, m *Manager, id, userID string, states map[string]*ModelState) {
	t.Helper()
	auth := &Auth{ID: id, Provider: "devin", Status: StatusActive, ModelStates: states}
	if userID != "" {
		auth.Attributes = map[string]string{"user_id": userID}
	}
	if _, err := m.Register(context.Background(), auth); err != nil {
		t.Fatalf("register %s: %v", id, err)
	}
	reg := registry.GetGlobalRegistry()
	reg.RegisterClient(id, "devin", devinFreeLimitTestModels)
	t.Cleanup(func() { reg.UnregisterClient(id) })
}

func markDevinFreeLimitRefusal(m *Manager, authID string) {
	retryAfter := 37 * time.Minute
	m.MarkResult(context.Background(), Result{
		AuthID:     authID,
		Provider:   "devin",
		Model:      "devin/swe-2-1",
		RetryAfter: &retryAfter,
		Error:      &Error{HTTPStatus: http.StatusTooManyRequests, Message: devinFreeLimitTestMessage},
	})
}

func devinModelCooledUntil(t *testing.T, m *Manager, authID, model string) time.Time {
	t.Helper()
	stored, ok := m.GetByID(authID)
	if !ok {
		t.Fatalf("auth %s missing", authID)
	}
	state := stored.ModelStates[model]
	if state == nil || !state.Unavailable {
		return time.Time{}
	}
	return state.NextRetryAfter
}

// Config reload swaps the cooldown store while refusals propagate; the
// propagation must read the store under the manager lock (run with -race).
// Refusals on both logins of a user also arrive at once, which must neither
// deadlock nor leave a login uncooled.
func TestDevinFreeLimitPropagationRacesStoreSwap(t *testing.T) {
	m := newDevinFreeLimitTestManager(t)
	base := uuid.NewString()
	const users = 16
	var logins []string
	for u := 0; u < users; u++ {
		userID := base + "-user-" + strconv.Itoa(u)
		for _, org := range []string{"org-a", "org-b"} {
			id := userID + "-" + org
			registerDevinTestLogin(t, m, id, userID, nil)
			logins = append(logins, id)
		}
	}

	stop := make(chan struct{})
	swapperDone := make(chan struct{})
	go func() {
		defer close(swapperDone)
		stores := []CooldownStateStore{&recordingCooldownStateStore{}, &recordingCooldownStateStore{}}
		for i := 0; ; i++ {
			select {
			case <-stop:
				return
			default:
			}
			m.SwapCooldownStateStore(context.Background(), stores[i%2], false)
			runtime.Gosched()
		}
	}()

	var wg sync.WaitGroup
	for _, id := range logins {
		wg.Add(1)
		go func() {
			defer wg.Done()
			markDevinFreeLimitRefusal(m, id)
		}()
	}
	wg.Wait()
	close(stop)
	<-swapperDone

	cooledUntil := time.Now().Add(36 * time.Minute)
	for _, id := range logins {
		for _, model := range []string{"devin/swe-2-1", "devin/swe-2-flash"} {
			if got := devinModelCooledUntil(t, m, id, model); got.Before(cooledUntil) {
				t.Fatalf("%s %s cooled until %v, want the stated reset (~37m)", id, model, got)
			}
		}
	}
}

func TestDevinFreeLimitPropagationPersistsSiblingLogins(t *testing.T) {
	m := newDevinFreeLimitTestManager(t)
	store := &recordingCooldownStateStore{}
	m.SetCooldownStateStore(store)
	base := uuid.NewString()
	var logins []string
	for _, org := range []string{"org-a", "org-b", "org-c"} {
		id := base + "-" + org
		registerDevinTestLogin(t, m, id, base+"-user", nil)
		logins = append(logins, id)
	}

	markDevinFreeLimitRefusal(m, logins[0])

	persisted := map[string]bool{}
	for _, record := range store.savedRecords() {
		if record.Model == "devin/swe-2-flash" && record.NextRetryAfter.After(time.Now().Add(36*time.Minute)) {
			persisted[record.AuthID] = true
		}
	}
	for _, id := range logins {
		if !persisted[id] {
			t.Fatalf("swe-2-flash cooldown of %s not persisted; saved records: %+v", id, store.savedRecords())
		}
	}
}

func TestDevinFreeLimitPropagationLeavesLoginsWithoutUserIDApart(t *testing.T) {
	m := newDevinFreeLimitTestManager(t)
	base := uuid.NewString()
	source, other := base+"-no-user-a", base+"-no-user-b"
	registerDevinTestLogin(t, m, source, "", nil)
	registerDevinTestLogin(t, m, other, "", nil)

	markDevinFreeLimitRefusal(m, source)

	if got := devinModelCooledUntil(t, m, source, "devin/swe-2-flash"); got.Before(time.Now().Add(36 * time.Minute)) {
		t.Fatalf("source login's other SWE model cooled until %v, want ~37m", got)
	}
	for _, model := range []string{"devin/swe-2-1", "devin/swe-2-flash"} {
		if got := devinModelCooledUntil(t, m, other, model); !got.IsZero() {
			t.Fatalf("login without a user_id cooled %s until %v by another login's refusal", model, got)
		}
	}
}

func TestDevinFreeLimitPropagationKeepsLongerCooldown(t *testing.T) {
	m := newDevinFreeLimitTestManager(t)
	base := uuid.NewString()
	userID := base + "-user"
	source, sibling := base+"-org-a", base+"-org-b"
	longer := time.Now().Add(3 * time.Hour)
	registerDevinTestLogin(t, m, source, userID, nil)
	registerDevinTestLogin(t, m, sibling, userID, map[string]*ModelState{
		"devin/swe-2-flash": {Status: StatusError, Unavailable: true, NextRetryAfter: longer},
	})

	markDevinFreeLimitRefusal(m, source)

	if got := devinModelCooledUntil(t, m, sibling, "devin/swe-2-flash"); !got.Equal(longer) {
		t.Fatalf("sibling's longer swe-2-flash cooldown changed to %v, want %v", got, longer)
	}
	if got := devinModelCooledUntil(t, m, sibling, "devin/swe-2-1"); got.Before(time.Now().Add(36*time.Minute)) || got.After(longer) {
		t.Fatalf("sibling swe-2-1 cooled until %v, want the stated reset (~37m)", got)
	}
}

func TestIsDevinFreeModelRateLimitMessage(t *testing.T) {
	if !isDevinFreeModelRateLimitMessage(devinFreeLimitTestMessage) {
		t.Fatal("live free-model refusal not recognised")
	}
	for _, msg := range []string{
		"Your weekly usage quota has been exhausted.",
		"Resource exhausted, please retry shortly.",
		"This request would exceed your account's rate limit.",
	} {
		if isDevinFreeModelRateLimitMessage(msg) {
			t.Fatalf("%q must not count as the free-model rate limit", msg)
		}
	}
	for model, want := range map[string]bool{
		"devin/swe-2-1": true, "swe-2-flash": true, "devin/swe-2-1(high)": true,
		"devin/claude-opus-5-5": false, "devin/gpt-6-2-sol": false, "": false,
	} {
		if got := isDevinFreeSWEModel(model); got != want {
			t.Fatalf("isDevinFreeSWEModel(%q) = %v, want %v", model, got, want)
		}
	}
}
