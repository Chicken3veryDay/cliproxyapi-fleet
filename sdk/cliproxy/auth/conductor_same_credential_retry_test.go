package auth

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/http/httptrace"
	"net/url"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/google/uuid"
	internalconfig "github.com/router-for-me/CLIProxyAPI/v8/internal/config"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/logging"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/registry"
	cliproxyexecutor "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/executor"
)

// scriptedCall is the outcome of one upstream call: an error before the stream
// or response, or, for streams, chunks.
type scriptedCall struct {
	err       error
	responded bool // the upstream sent a status and headers before err
	chunks    []cliproxyexecutor.StreamChunk
	run       func(ctx context.Context) error
}

type scriptedExecutor struct {
	mu     sync.Mutex
	script []scriptedCall // calls past the end succeed
	auths  []string
}

func (*scriptedExecutor) Identifier() string { return "claude" }

func (e *scriptedExecutor) next(ctx context.Context, auth *Auth) scriptedCall {
	e.mu.Lock()
	e.auths = append(e.auths, auth.ID)
	var call scriptedCall
	if len(e.script) > 0 {
		call, e.script = e.script[0], e.script[1:]
	}
	e.mu.Unlock()
	if call.responded {
		logging.SetResponseHeaders(ctx, http.Header{"Request-Id": {"req_1"}})
	}
	if call.run != nil {
		call.err = call.run(ctx)
	}
	return call
}

func (e *scriptedExecutor) Execute(ctx context.Context, auth *Auth, _ cliproxyexecutor.Request, _ cliproxyexecutor.Options) (cliproxyexecutor.Response, error) {
	if call := e.next(ctx, auth); call.err != nil {
		return cliproxyexecutor.Response{}, call.err
	}
	return cliproxyexecutor.Response{Payload: []byte("ok")}, nil
}

func (e *scriptedExecutor) ExecuteStream(ctx context.Context, auth *Auth, _ cliproxyexecutor.Request, _ cliproxyexecutor.Options) (*cliproxyexecutor.StreamResult, error) {
	call := e.next(ctx, auth)
	if call.err != nil {
		return nil, call.err
	}
	if call.chunks == nil {
		call.chunks = []cliproxyexecutor.StreamChunk{{Payload: []byte("ok")}}
	}
	chunks := make(chan cliproxyexecutor.StreamChunk, len(call.chunks))
	for _, chunk := range call.chunks {
		chunks <- chunk
	}
	close(chunks)
	return &cliproxyexecutor.StreamResult{Chunks: chunks}, nil
}

func (*scriptedExecutor) Refresh(_ context.Context, auth *Auth) (*Auth, error) { return auth, nil }

func (e *scriptedExecutor) CountTokens(ctx context.Context, auth *Auth, req cliproxyexecutor.Request, opts cliproxyexecutor.Options) (cliproxyexecutor.Response, error) {
	return e.Execute(ctx, auth, req, opts)
}

func (*scriptedExecutor) HttpRequest(context.Context, *Auth, *http.Request) (*http.Response, error) {
	return nil, errors.New("not implemented")
}

func (e *scriptedExecutor) setScript(calls ...scriptedCall) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.script, e.auths = calls, nil
}

func (e *scriptedExecutor) calls() []string {
	e.mu.Lock()
	defer e.mu.Unlock()
	return slices.Clone(e.auths)
}

type sameCredentialRetryFixture struct {
	manager  *Manager
	executor *scriptedExecutor
	model    string
	opts     cliproxyexecutor.Options
	bound    string
	other    string
}

// newSameCredentialRetryFixture sets up two credentials and, with affinity, a
// session already bound to one of them.
func newSameCredentialRetryFixture(t *testing.T, affinity bool, requestRetry int) *sameCredentialRetryFixture {
	t.Helper()
	withQuotaCooldownEnabled(t)
	var selector Selector = &FillFirstSelector{}
	if affinity {
		sessionSelector := NewSessionAffinitySelectorWithConfig(SessionAffinityConfig{Fallback: selector, RebindOn: SessionAffinityRebindOnQuota})
		t.Cleanup(sessionSelector.Stop)
		selector = sessionSelector
	}
	f := &sameCredentialRetryFixture{
		manager:  NewManager(nil, selector, nil),
		executor: &scriptedExecutor{},
		model:    "claude-same-credential-" + uuid.NewString(),
		opts:     cliproxyexecutor.Options{Headers: http.Header{"X-Claude-Code-Session-Id": {uuid.NewString()}}},
	}
	f.manager.SetRetryConfig(requestRetry, 0, 0)
	f.manager.RegisterExecutor(f.executor)
	ids := []string{"a-" + uuid.NewString(), "b-" + uuid.NewString()}
	for _, id := range ids {
		registry.GetGlobalRegistry().RegisterClient(id, "claude", []*registry.ModelInfo{{ID: f.model}})
		t.Cleanup(func() { registry.GetGlobalRegistry().UnregisterClient(id) })
		if _, errRegister := f.manager.Register(context.Background(), &Auth{ID: id, Provider: "claude"}); errRegister != nil {
			t.Fatalf("register auth: %v", errRegister)
		}
	}
	if _, errCall := f.call(context.Background(), false); errCall != nil {
		t.Fatalf("first request: %v", errCall)
	}
	f.bound = f.executor.calls()[0]
	f.other = ids[0]
	if f.other == f.bound {
		f.other = ids[1]
	}
	return f
}

func (f *sameCredentialRetryFixture) call(ctx context.Context, stream bool) (string, error) {
	req := cliproxyexecutor.Request{Model: f.model}
	if !stream {
		resp, errExecute := f.manager.Execute(ctx, []string{"claude"}, req, f.opts)
		return string(resp.Payload), errExecute
	}
	result, errStream := f.manager.ExecuteStream(ctx, []string{"claude"}, req, f.opts)
	if errStream != nil {
		return "", errStream
	}
	var payload []byte
	for chunk := range result.Chunks {
		if chunk.Err != nil {
			return string(payload), chunk.Err
		}
		payload = append(payload, chunk.Payload...)
	}
	return string(payload), nil
}

func (f *sameCredentialRetryFixture) wantCalls(t *testing.T, want ...string) {
	t.Helper()
	if got := f.executor.calls(); !slices.Equal(got, want) {
		t.Fatalf("credentials called = %v, want %v (bound = %s)", got, want, f.bound)
	}
}

func forEachExecutionPath(t *testing.T, run func(t *testing.T, stream bool)) {
	t.Run("execute", func(t *testing.T) { run(t, false) })
	t.Run("stream", func(t *testing.T) { run(t, true) })
}

func claudePostError(err error) error {
	return &url.Error{Op: "Post", URL: "https://api.anthropic.com/v1/messages?beta=true", Err: err}
}

func badRecordMACError() error {
	return claudePostError(&net.OpError{Op: "remote error", Err: errors.New("tls: bad record MAC")})
}

// corruptingConn damages the ciphertext of large writes, as a faulty link does.
type corruptingConn struct{ net.Conn }

func (c corruptingConn) Write(p []byte) (int, error) {
	if len(p) > 4096 {
		p = bytes.Clone(p)
		p[len(p)-1] ^= 0xff
	}
	return c.Conn.Write(p)
}

func postOnce(ctx context.Context, client *http.Client, target string, size int) error {
	req, errRequest := http.NewRequestWithContext(ctx, http.MethodPost, target, bytes.NewReader(make([]byte, size)))
	if errRequest != nil {
		return errRequest
	}
	resp, errDo := client.Do(req)
	if errDo != nil {
		return errDo
	}
	return resp.Body.Close()
}

func TestSameCredentialRetryRecoversConnectionLoss(t *testing.T) {
	forEachExecutionPath(t, func(t *testing.T, stream bool) {
		f := newSameCredentialRetryFixture(t, true, 3)
		hook := setupTestLoggerHook(t)

		// The first connection corrupts the upload, so the server really
		// answers with a bad_record_mac alert or drops the connection.
		server := httptest.NewUnstartedServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
			_, _ = io.Copy(io.Discard, r.Body)
		}))
		server.Config.ErrorLog = nil
		server.StartTLS()
		defer server.Close()
		var dials atomic.Int32
		transport := server.Client().Transport.(*http.Transport).Clone()
		transport.DialContext = func(ctx context.Context, network, addr string) (net.Conn, error) {
			conn, errDial := new(net.Dialer).DialContext(ctx, network, addr)
			if errDial == nil && dials.Add(1) == 1 {
				conn = corruptingConn{conn}
			}
			return conn, errDial
		}
		defer transport.CloseIdleConnections()
		client := &http.Client{Transport: transport}
		post := scriptedCall{run: func(ctx context.Context) error {
			return postOnce(ctx, client, server.URL, 1<<20)
		}}

		f.executor.setScript(post, post)
		payload, errCall := f.call(context.Background(), stream)
		if errCall != nil || payload != "ok" {
			t.Fatalf("call = (%q, %v), want ok", payload, errCall)
		}
		f.wantCalls(t, f.bound, f.bound)
		if got := dials.Load(); got != 2 {
			t.Fatalf("connections opened = %d, want 2", got)
		}
		var retries int
		for _, entry := range hook.AllEntries() {
			if strings.Contains(entry.Message, "retrying once on the same credential") {
				retries++
			}
			if strings.Contains(entry.Message, "upstream execution failed") {
				t.Fatalf("recovered connection loss was logged as a failure: %s", entry.Message)
			}
		}
		if retries != 1 {
			t.Fatalf("same-credential retry log lines = %d, want 1", retries)
		}
		assertNoCooldown(t, f.manager, f.bound, f.model)
	})
}

func TestSameCredentialRetryFailsOverAfterSecondLoss(t *testing.T) {
	forEachExecutionPath(t, func(t *testing.T, stream bool) {
		f := newSameCredentialRetryFixture(t, true, 3)
		f.executor.setScript(scriptedCall{err: badRecordMACError()}, scriptedCall{err: badRecordMACError()})
		if _, errCall := f.call(context.Background(), stream); errCall != nil {
			t.Fatalf("call: %v", errCall)
		}
		f.wantCalls(t, f.bound, f.bound, f.other)

		// The failover did not move the session.
		f.executor.setScript()
		if _, errCall := f.call(context.Background(), stream); errCall != nil {
			t.Fatalf("next call: %v", errCall)
		}
		f.wantCalls(t, f.bound)
	})
}

// A lasting outage costs one attempt more than the request-retry rounds do.
func TestSameCredentialRetryIsOncePerRequest(t *testing.T) {
	forEachExecutionPath(t, func(t *testing.T, stream bool) {
		f := newSameCredentialRetryFixture(t, true, 2)
		f.executor.setScript(slices.Repeat([]scriptedCall{{err: dialRefusedError()}}, 20)...)
		if _, errCall := f.call(context.Background(), stream); !errors.Is(errCall, syscall.ECONNREFUSED) {
			t.Fatalf("call error = %v, want connection refused", errCall)
		}
		f.wantCalls(t, f.bound, f.bound, f.other, f.bound, f.other, f.bound, f.other)
	})
}

func TestSameCredentialRetrySkipsOtherFailures(t *testing.T) {
	status := func(code int) scriptedCall {
		return scriptedCall{err: statusErrorLogTestError{message: "upstream status", statusCode: code}}
	}
	cases := []struct {
		name string
		call scriptedCall
	}{
		{name: "403", call: status(http.StatusForbidden)},
		{name: "429", call: status(http.StatusTooManyRequests)},
		{name: "500", call: status(http.StatusInternalServerError)},
		{name: "503", call: status(http.StatusServiceUnavailable)},
		{name: "timeout", call: scriptedCall{err: claudePostError(&net.OpError{Op: "read", Net: "tcp", Err: syscall.ETIMEDOUT})}},
		{name: "after response headers", call: scriptedCall{err: io.ErrUnexpectedEOF, responded: true}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			forEachExecutionPath(t, func(t *testing.T, stream bool) {
				f := newSameCredentialRetryFixture(t, true, 1)
				f.executor.setScript(tc.call)
				if _, errCall := f.call(context.Background(), stream); errCall != nil {
					t.Fatalf("call: %v", errCall)
				}
				f.wantCalls(t, f.bound, f.other)
			})
		})
	}
	t.Run("no session binding", func(t *testing.T) {
		forEachExecutionPath(t, func(t *testing.T, stream bool) {
			f := newSameCredentialRetryFixture(t, false, 1)
			f.executor.setScript(scriptedCall{err: badRecordMACError()})
			if _, errCall := f.call(context.Background(), stream); errCall != nil {
				t.Fatalf("call: %v", errCall)
			}
			f.wantCalls(t, f.bound, f.other)
		})
	})
}

// The executor recorded no headers in these cases, but the upstream answered.
func TestSameCredentialRetryNotAfterUnrecordedAnswer(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		switch r.URL.Path {
		case "/reject":
			w.WriteHeader(http.StatusUnsupportedMediaType)
		case "/drop":
			panic(http.ErrAbortHandler)
		}
	}))
	defer server.Close()
	cases := map[string]func(ctx context.Context) error{
		"undecodable 200": func(ctx context.Context) error {
			if errPost := postOnce(ctx, server.Client(), server.URL, 1); errPost != nil {
				return errPost
			}
			return io.ErrUnexpectedEOF
		},
		"plain resend lost after 415": func(ctx context.Context) error {
			if errPost := postOnce(ctx, server.Client(), server.URL+"/reject", 1); errPost != nil {
				return errPost
			}
			return postOnce(ctx, server.Client(), server.URL+"/drop", 1)
		},
	}
	for name, run := range cases {
		t.Run(name, func(t *testing.T) {
			forEachExecutionPath(t, func(t *testing.T, stream bool) {
				f := newSameCredentialRetryFixture(t, true, 1)
				f.executor.setScript(scriptedCall{run: run})
				if _, errCall := f.call(context.Background(), stream); errCall != nil {
					t.Fatalf("call: %v", errCall)
				}
				f.wantCalls(t, f.bound, f.other)
			})
		})
	}
}

func TestSameCredentialRetryAfterConcurrencyRequeue(t *testing.T) {
	refused := scriptedCall{responded: true, run: func(ctx context.Context) error {
		if trace := httptrace.ContextClientTrace(ctx); trace != nil {
			trace.GotFirstResponseByte()
		}
		return slotFullError()
	}}
	refusedInStream := scriptedCall{responded: true, chunks: []cliproxyexecutor.StreamChunk{{Err: slotFullError()}}}
	cases := []struct {
		name    string
		stream  bool
		refusal scriptedCall
	}{
		{name: "execute", refusal: refused},
		{name: "stream", stream: true, refusal: refused},
		{name: "stream bootstrap", stream: true, refusal: refusedInStream},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			f := newSameCredentialRetryFixture(t, true, 1)
			enabled := true
			f.manager.SetConfig(&internalconfig.Config{ConcurrencyQueue: internalconfig.ConcurrencyQueueConfig{
				Enabled:      &enabled,
				InitialLimit: 2,
				Providers:    map[string]internalconfig.ConcurrencyQueueProviderConfig{"claude": {Enabled: &enabled, InitialLimit: 2}},
			}})
			f.manager.SetConcurrencyClock(time.Now, func(time.Duration) <-chan time.Time {
				elapsed := make(chan time.Time, 1)
				elapsed <- time.Now()
				return elapsed
			})
			f.executor.setScript(tc.refusal, scriptedCall{err: badRecordMACError()})
			if _, errCall := f.call(context.Background(), tc.stream); errCall != nil {
				t.Fatalf("call: %v", errCall)
			}
			f.wantCalls(t, f.bound, f.bound, f.bound)
		})
	}
}

func TestSameCredentialRetryRespectsZeroRequestRetry(t *testing.T) {
	forEachExecutionPath(t, func(t *testing.T, stream bool) {
		f := newSameCredentialRetryFixture(t, true, 0)
		f.executor.setScript(scriptedCall{err: badRecordMACError()})
		if _, errCall := f.call(context.Background(), stream); errCall != nil {
			t.Fatalf("call: %v", errCall)
		}
		f.wantCalls(t, f.bound, f.other)
	})
}

func TestSameCredentialRetryNeverOnPaidKey(t *testing.T) {
	for _, operation := range []string{"execute", "stream"} {
		t.Run(operation, func(t *testing.T) {
			m, e, call := newHubFallbackTest(t, operation, "codex", 0, "sub", "paid")
			paid, _ := m.GetByID(e.authIDs["paid"])
			paid.Metadata["request_retry"] = 1
			if _, errUpdate := m.Update(context.Background(), paid); errUpdate != nil {
				t.Fatal(errUpdate)
			}
			// The session moves to the paid key while the subscription cools down.
			e.failures["sub"] = []error{&Error{HTTPStatus: http.StatusTooManyRequests, Message: `{"error":{"type":"usage_limit_reached","message":"The usage limit has been reached"}}`}}
			if errCall := call(); errCall != nil {
				t.Fatalf("first call: %v", errCall)
			}
			if bound, _ := m.LookupSessionAffinity("codex", e.model, hubFallbackSessionID); bound == nil || bound.ID != paid.ID {
				t.Fatalf("session bound to %v, want the paid key", bound)
			}
			hook := setupTestLoggerHook(t)
			e.failures["paid"] = []error{badRecordMACError()}
			_ = call()
			for _, entry := range hook.AllEntries() {
				if strings.Contains(entry.Message, "retrying once on the same credential") {
					t.Fatalf("paid key was sent twice: %s", entry.Message)
				}
			}
		})
	}
}

func TestSameCredentialRetryNotAfterFirstStreamedByte(t *testing.T) {
	f := newSameCredentialRetryFixture(t, true, 3)
	f.executor.setScript(scriptedCall{chunks: []cliproxyexecutor.StreamChunk{{Payload: []byte("partial")}, {Err: badRecordMACError()}}})
	payload, errCall := f.call(context.Background(), true)
	if payload != "partial" || errCall == nil {
		t.Fatalf("call = (%q, %v), want the partial payload and the connection error", payload, errCall)
	}
	f.wantCalls(t, f.bound)
}

func TestSameCredentialRetryCanceled(t *testing.T) {
	for _, during := range []string{"first attempt", "retry"} {
		t.Run(during, func(t *testing.T) {
			forEachExecutionPath(t, func(t *testing.T, stream bool) {
				f := newSameCredentialRetryFixture(t, true, 3)
				ctx, cancel := context.WithCancel(context.Background())
				defer cancel()
				canceled := scriptedCall{run: func(context.Context) error {
					cancel()
					return badRecordMACError()
				}}
				want := []string{f.bound}
				if during == "retry" {
					f.executor.setScript(scriptedCall{err: badRecordMACError()}, canceled)
					want = append(want, f.bound)
				} else {
					f.executor.setScript(canceled)
				}
				if _, errCall := f.call(ctx, stream); !errors.Is(errCall, context.Canceled) {
					t.Fatalf("call error = %v, want context.Canceled", errCall)
				}
				f.wantCalls(t, want...)
			})
		})
	}
}

func TestIsRepeatableConnectionLoss(t *testing.T) {
	quick, slow := sameCredentialRetryMaxDialTime/10, sameCredentialRetryMaxDialTime*3
	noSuchHost := claudePostError(&net.OpError{Op: "dial", Net: "tcp", Err: &net.DNSError{Err: "no such host", Name: "api.anthropic.com", IsNotFound: true}})
	cases := []struct {
		name        string
		err         error
		quick, slow bool
	}{
		{name: "bad record MAC", err: badRecordMACError(), quick: true, slow: true},
		{name: "closed connection", err: claudePostError(&net.OpError{Op: "write", Net: "tcp", Err: net.ErrClosed}), quick: true, slow: true},
		{name: "reset by peer", err: claudePostError(&net.OpError{Op: "write", Net: "tcp", Err: syscall.ECONNRESET}), quick: true, slow: true},
		{name: "EOF", err: claudePostError(io.EOF), quick: true, slow: true},
		{name: "refused", err: dialRefusedError(), quick: true},
		{name: "no such host", err: noSuchHost, quick: true},
		{name: "dial timeout", err: claudePostError(fmt.Errorf("claude tls: dial upstream: %w", &net.OpError{Op: "dial", Net: "tcp", Err: syscall.ETIMEDOUT}))},
		{name: "configured handshake timeout", err: claudePostError(cliproxyexecutor.NewConfiguredTLSHandshakeTimeoutError(context.DeadlineExceeded))},
		{name: "caller deadline", err: claudePostError(context.DeadlineExceeded)},
		{name: "status", err: statusErrorLogTestError{message: "connection reset", statusCode: http.StatusBadGateway}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := isRepeatableConnectionLoss(tc.err, quick); got != tc.quick {
				t.Fatalf("quick failure repeatable = %t, want %t", got, tc.quick)
			}
			if got := isRepeatableConnectionLoss(tc.err, slow); got != tc.slow {
				t.Fatalf("slow failure repeatable = %t, want %t", got, tc.slow)
			}
		})
	}
}

func TestAuthForFreshConnectionDisablesPool(t *testing.T) {
	if plain := (&Auth{ID: "oauth"}); authForFreshConnection(plain) != plain {
		t.Fatal("a credential without a pool must be passed through unchanged")
	}
	pooled := &Auth{ID: "key", ProxyConnectionPool: &ProxyConnectionPoolOverride{}}
	fresh := authForFreshConnection(pooled)
	if fresh.ProxyConnectionPool.MaxIdleConnsPerHost == nil || *fresh.ProxyConnectionPool.MaxIdleConnsPerHost != 0 {
		t.Fatalf("retry pool settings = %+v, want no idle connections", fresh.ProxyConnectionPool)
	}
	if pooled.ProxyConnectionPool.MaxIdleConnsPerHost != nil {
		t.Fatal("the credential itself was changed")
	}
}
