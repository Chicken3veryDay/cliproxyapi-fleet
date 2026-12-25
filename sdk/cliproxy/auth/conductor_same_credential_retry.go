package auth

import (
	"context"
	"errors"
	"net"
	"net/http/httptrace"
	"strings"
	"sync/atomic"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v8/internal/logging"
	cliproxyexecutor "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/executor"
)

// sameCredentialRetryMaxDialTime is how long a failed dial or DNS lookup may
// have taken and still be repeated, so an outage costs one quick attempt.
const sameCredentialRetryMaxDialTime = time.Second

// executeOnCredential runs one upstream call and, when a session-bound request
// lost its connection before any response, repeats it once on the same
// credential: another credential would have to write the session's whole prompt
// cache again. A second failure goes through the normal failover.
func (m *Manager) executeOnCredential(ctx context.Context, executor ProviderExecutor, auth *Auth, provider string, req cliproxyexecutor.Request, opts cliproxyexecutor.Options, executionSeq *uint64) (cliproxyexecutor.Response, error) {
	ctx = withUpstreamAnswerTrace(ctx)
	started := time.Now()
	resp, errExec := m.executeWithConcurrencySlot(ctx, executor, auth, provider, req, opts, executionSeq)
	if !m.claimSameCredentialRetry(ctx, auth, provider, req.Model, opts, time.Since(started), errExec) {
		return resp, errExec
	}
	*executionSeq = m.nextExecutionSeq()
	return m.executeWithConcurrencySlot(ctx, executor, authForFreshConnection(auth), provider, req, opts, executionSeq)
}

// executeStreamOnCredential is executeOnCredential for streams. Only a failure
// to open the stream is repeated, never one delivered through its chunks.
func (m *Manager) executeStreamOnCredential(ctx context.Context, executor ProviderExecutor, auth *Auth, provider string, req cliproxyexecutor.Request, opts cliproxyexecutor.Options, executionSeq *uint64) (*cliproxyexecutor.StreamResult, error) {
	ctx = withUpstreamAnswerTrace(ctx)
	started := time.Now()
	result, errStream := m.executeStreamWithConcurrencySlot(ctx, executor, auth, provider, req, opts, executionSeq)
	if !m.claimSameCredentialRetry(ctx, auth, provider, req.Model, opts, time.Since(started), errStream) {
		return result, errStream
	}
	discardStreamResult(result)
	*executionSeq = m.nextExecutionSeq()
	return m.executeStreamWithConcurrencySlot(ctx, executor, authForFreshConnection(auth), provider, req, opts, executionSeq)
}

// claimSameCredentialRetry reports whether the failed call may be repeated on
// auth, and uses up the one such retry a client request has across all rounds.
func (m *Manager) claimSameCredentialRetry(ctx context.Context, auth *Auth, provider, model string, opts cliproxyexecutor.Options, elapsed time.Duration, err error) bool {
	if err == nil || ctx == nil || ctx.Err() != nil || auth == nil || m.HomeEnabled() {
		return false
	}
	// Every send on a paid key costs money, and a request-retry of 0 asks for a
	// single send.
	defaultRetry, _, _ := m.retrySettings()
	if isPaidKey(auth) || EffectiveRequestRetryLimit(auth, defaultRetry) <= 0 {
		return false
	}
	// A reused upstream websocket (execution session) shows no sign of an
	// answer, so its failures cannot be told apart.
	if upstreamAnswered(ctx) || sessionMetadataString(opts.Metadata, cliproxyexecutor.ExecutionSessionMetadataKey) != "" {
		return false
	}
	err = normalizeSubscriptionTransport(ctx, auth, err)
	if !isRepeatableConnectionLoss(err, elapsed) {
		return false
	}
	if _, configured := matchRequestScopedErrorAction(auth, err, m.requestScopedErrorConfig(ctx)); configured {
		return false
	}
	affinity, ok := m.Selector().(*SessionAffinitySelector)
	if !ok || affinity == nil {
		return false
	}
	affinityModel := sessionMetadataString(opts.Metadata, cliproxyexecutor.SessionAffinityModelMetadataKey)
	if boundID, _ := affinity.peekBoundAuthForRequest([]string{provider}, affinityModel, opts); boundID != auth.ID {
		return false
	}
	if !requestAttemptedAuthsFromContext(ctx).claimSameCredentialRetry() {
		return false
	}
	// A paid key that ends up serving this request must still count as temporary.
	subscriptionRetryFromContext(ctx).observeFailure(ctx, auth, err)
	logEntryWithRequestID(ctx).Warnf("upstream connection lost before a response, retrying once on the same credential: provider=%s model=%s auth=%s duration=%s err=%s",
		provider, model, formatAuthIdentity(auth, provider), elapsed.Round(time.Millisecond), safeErrorDiagnosticForLog(err))
	return true
}

type upstreamAnsweredContextKey struct{}

// withUpstreamAnswerTrace lets upstreamAnswered see the first response byte of
// every HTTP request sent with ctx. Executors record response headers only
// later, and not at all for a response they fail to decode or replace.
func withUpstreamAnswerTrace(ctx context.Context) context.Context {
	answered := new(atomic.Bool)
	ctx = context.WithValue(ctx, upstreamAnsweredContextKey{}, answered)
	return httptrace.WithClientTrace(ctx, &httptrace.ClientTrace{
		GotFirstResponseByte: func() { answered.Store(true) },
	})
}

// upstreamAnswered also checks the recorded headers, the only sign of an answer
// from executors that do not use an HTTP client, such as the AI Studio relay.
func upstreamAnswered(ctx context.Context) bool {
	answered, _ := ctx.Value(upstreamAnsweredContextKey{}).(*atomic.Bool)
	return (answered != nil && answered.Load()) || len(logging.GetResponseHeaders(ctx)) > 0
}

// forgetUpstreamAnswer clears the answer to an attempt that is sent again.
func forgetUpstreamAnswer(ctx context.Context) {
	if answered, _ := ctx.Value(upstreamAnsweredContextKey{}).(*atomic.Bool); answered != nil {
		answered.Store(false)
	}
	logging.SetResponseHeaders(ctx, nil)
}

func (s *requestAuthIDSet) claimSameCredentialRetry() bool {
	if s == nil {
		return false
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.sameCredentialRetried {
		return false
	}
	s.sameCredentialRetried = true
	return true
}

// isRepeatableConnectionLoss reports a transport failure that is worth one more
// immediate attempt. Timeouts and slow dials are not: the client already waited.
func isRepeatableConnectionLoss(err error, elapsed time.Duration) bool {
	if !isTransientTransportError(err) || isRequestInvalidError(err) {
		return false
	}
	// Matched by text because url.Error hides a wrapped error's Timeout().
	message := strings.ToLower(err.Error())
	if strings.Contains(message, "timeout") || strings.Contains(message, "timed out") {
		return false
	}
	var dnsErr *net.DNSError
	var opErr *net.OpError
	dialFailed := errors.As(err, &dnsErr) || (errors.As(err, &opErr) && opErr.Op == "dial")
	return !dialFailed || elapsed <= sameCredentialRetryMaxDialTime
}

// authForFreshConnection turns off the connection pool an API key may have opted
// into, so the retry cannot pick up another idle, possibly dead connection.
// Transports that executors share between credentials ignore the setting; they
// drop the connection that failed but may reuse another idle one.
func authForFreshConnection(auth *Auth) *Auth {
	if auth.ProxyConnectionPool == nil {
		return auth
	}
	fresh := auth.Clone()
	noIdle := 0
	fresh.ProxyConnectionPool.MaxIdleConnsPerHost = &noIdle
	return fresh
}
