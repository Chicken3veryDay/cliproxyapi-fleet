package auth

import (
	"context"
	"net/http"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/registry"
	cliproxyexecutor "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/executor"
)

const followerRevokedMessage = `{"type":"error","error":{"type":"authentication_error","message":"OAuth access token has been revoked."}}`

// followerRevokedExecutor answers 401 "OAuth access token has been revoked." for
// the token its refresher replaced, like Anthropic right after another hub
// refreshed the shared grant, and serves any other token.
type followerRevokedExecutor struct {
	revoked string

	mu      sync.Mutex
	calls   []string
	onError func()
}

func (e *followerRevokedExecutor) Identifier() string { return "claude" }

func (e *followerRevokedExecutor) attempt(auth *Auth) error {
	token := authAccessToken(auth)
	e.mu.Lock()
	e.calls = append(e.calls, token)
	onError := e.onError
	e.mu.Unlock()
	if token != e.revoked {
		return nil
	}
	if onError != nil {
		onError()
	}
	return &Error{HTTPStatus: http.StatusUnauthorized, Message: followerRevokedMessage}
}

func (e *followerRevokedExecutor) Execute(_ context.Context, auth *Auth, _ cliproxyexecutor.Request, _ cliproxyexecutor.Options) (cliproxyexecutor.Response, error) {
	if err := e.attempt(auth); err != nil {
		return cliproxyexecutor.Response{}, err
	}
	return cliproxyexecutor.Response{Payload: []byte(authAccessToken(auth))}, nil
}

func (e *followerRevokedExecutor) ExecuteStream(_ context.Context, auth *Auth, _ cliproxyexecutor.Request, _ cliproxyexecutor.Options) (*cliproxyexecutor.StreamResult, error) {
	if err := e.attempt(auth); err != nil {
		return nil, err
	}
	ch := make(chan cliproxyexecutor.StreamChunk, 1)
	ch <- cliproxyexecutor.StreamChunk{Payload: []byte(authAccessToken(auth))}
	close(ch)
	return &cliproxyexecutor.StreamResult{Chunks: ch}, nil
}

func (e *followerRevokedExecutor) Refresh(_ context.Context, auth *Auth) (*Auth, error) {
	return auth, nil
}

func (e *followerRevokedExecutor) CountTokens(context.Context, *Auth, cliproxyexecutor.Request, cliproxyexecutor.Options) (cliproxyexecutor.Response, error) {
	return cliproxyexecutor.Response{}, nil
}

func (e *followerRevokedExecutor) HttpRequest(context.Context, *Auth, *http.Request) (*http.Response, error) {
	return nil, nil
}

func (e *followerRevokedExecutor) tokens() []string {
	e.mu.Lock()
	defer e.mu.Unlock()
	return append([]string(nil), e.calls...)
}

// newFollowerFixture registers one Claude OAuth login the way the follower hub
// holds it: an access token and no refresh token (only the refresher hub may
// refresh a rotating grant).
func newFollowerFixture(t *testing.T) (*Manager, *followerRevokedExecutor, *Auth, string) {
	t.Helper()
	model := "claude-opus-5-5"
	auth := &Auth{ID: "follower-" + uuid.NewString(), Provider: "claude", Status: StatusActive,
		Metadata: map[string]any{"type": "claude", "access_token": "revoked-token", "email": "f@example.com"}}
	executor := &followerRevokedExecutor{revoked: "revoked-token"}
	m := NewManager(nil, nil, nil)
	m.RegisterExecutor(executor)
	reg := registry.GetGlobalRegistry()
	reg.RegisterClient(auth.ID, "claude", []*registry.ModelInfo{{ID: model}})
	t.Cleanup(func() { reg.UnregisterClient(auth.ID) })
	if _, err := m.Register(context.Background(), auth); err != nil {
		t.Fatalf("register: %v", err)
	}
	return m, executor, auth, model
}

// deliverReplacedToken stands in for the auth-file watcher loading the file
// that cliproxy-auth-follow copied from the refresher hub.
func deliverReplacedToken(t *testing.T, m *Manager, id, token string) {
	t.Helper()
	current, ok := m.GetByID(id)
	if !ok {
		t.Errorf("auth %s missing", id)
		return
	}
	next := current.Clone()
	next.Metadata = map[string]any{"type": "claude", "access_token": token, "email": "f@example.com"}
	if _, err := m.Update(context.Background(), next); err != nil {
		t.Errorf("update: %v", err)
	}
}

func setFollowerTokenReplaceWait(t *testing.T, wait time.Duration) {
	t.Helper()
	prev := followerTokenReplaceWait
	followerTokenReplaceWait = wait
	t.Cleanup(func() { followerTokenReplaceWait = prev })
}

// The refresher hub revokes the old access token the moment it refreshes; the
// follower must wait for the replaced token and retry instead of failing the
// client call with 401.
func TestFollowerRevokedTokenWaitsForReplacementAndRetries(t *testing.T) {
	setFollowerTokenReplaceWait(t, time.Minute)
	m, executor, auth, model := newFollowerFixture(t)
	executor.onError = func() { go deliverReplacedToken(t, m, auth.ID, "replaced-token") }

	resp, err := m.Execute(context.Background(), []string{"claude"}, cliproxyexecutor.Request{Model: model}, cliproxyexecutor.Options{})
	if err != nil {
		t.Fatalf("Execute = %v, want success on the replaced token", err)
	}
	if got := string(resp.Payload); got != "replaced-token" {
		t.Fatalf("payload = %q, want replaced-token", got)
	}
	if got := executor.tokens(); len(got) != 2 || got[0] != "revoked-token" || got[1] != "replaced-token" {
		t.Fatalf("upstream calls = %v, want [revoked-token replaced-token]", got)
	}
	updated, _ := m.GetByID(auth.ID)
	if updated.Unavailable || (updated.ModelStates[model] != nil && updated.ModelStates[model].Unavailable) {
		t.Fatalf("follower credential was cooled by a revoked token it then replaced: %+v", updated.ModelStates[model])
	}
}

func TestFollowerRevokedTokenStreamWaitsForReplacementAndRetries(t *testing.T) {
	setFollowerTokenReplaceWait(t, time.Minute)
	m, executor, auth, model := newFollowerFixture(t)
	executor.onError = func() { go deliverReplacedToken(t, m, auth.ID, "replaced-token") }

	stream, err := m.ExecuteStream(context.Background(), []string{"claude"}, cliproxyexecutor.Request{Model: model}, cliproxyexecutor.Options{Stream: true})
	if err != nil {
		t.Fatalf("ExecuteStream = %v, want success on the replaced token", err)
	}
	var got string
	for chunk := range stream.Chunks {
		if chunk.Err != nil {
			t.Fatalf("stream chunk error: %v", chunk.Err)
		}
		got += string(chunk.Payload)
	}
	if got != "replaced-token" {
		t.Fatalf("stream payload = %q, want replaced-token", got)
	}
}

// Calls that arrive while the replacement is in flight also wait for it rather
// than finding the credential cooled (the 503s seen after the 401).
func TestFollowerRevokedTokenConcurrentCallsAllSucceed(t *testing.T) {
	setFollowerTokenReplaceWait(t, time.Minute)
	m, executor, auth, model := newFollowerFixture(t)
	const calls = 6
	var refused sync.WaitGroup
	refused.Add(calls)
	var once sync.Once
	executor.onError = func() {
		refused.Done()
	}
	go func() {
		refused.Wait()
		once.Do(func() { deliverReplacedToken(t, m, auth.ID, "replaced-token") })
	}()

	var wg sync.WaitGroup
	errs := make(chan error, calls)
	for i := 0; i < calls; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, err := m.Execute(context.Background(), []string{"claude"}, cliproxyexecutor.Request{Model: model}, cliproxyexecutor.Options{})
			errs <- err
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatalf("a concurrent call failed while the token was being replaced: %v", err)
		}
	}
}

// The wait is bounded: with no replacement the call fails as before.
func TestFollowerRevokedTokenWaitIsBounded(t *testing.T) {
	setFollowerTokenReplaceWait(t, 50*time.Millisecond)
	m, executor, _, model := newFollowerFixture(t)

	_, err := m.Execute(context.Background(), []string{"claude"}, cliproxyexecutor.Request{Model: model}, cliproxyexecutor.Options{})
	if got := statusCodeFromError(err); got != http.StatusUnauthorized {
		t.Fatalf("status = %d (err %v), want the upstream 401 once the wait ends", got, err)
	}
	if got := executor.tokens(); len(got) != 1 {
		t.Fatalf("upstream calls = %v, want one", got)
	}
}

// A client that goes away ends the wait at once.
func TestFollowerRevokedTokenWaitEndsWithTheRequest(t *testing.T) {
	setFollowerTokenReplaceWait(t, time.Hour)
	m, executor, _, model := newFollowerFixture(t)
	ctx, cancel := context.WithCancel(context.Background())
	executor.onError = cancel

	done := make(chan error, 1)
	go func() {
		_, err := m.Execute(ctx, []string{"claude"}, cliproxyexecutor.Request{Model: model}, cliproxyexecutor.Options{})
		done <- err
	}()
	select {
	case err := <-done:
		if err == nil {
			t.Fatal("Execute succeeded on a revoked token with no replacement")
		}
	case <-time.After(10 * time.Second):
		t.Fatal("a canceled request kept waiting for a replaced token")
	}
}
