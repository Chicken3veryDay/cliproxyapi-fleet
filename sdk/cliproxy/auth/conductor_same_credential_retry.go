package auth

import (
	"context"
	"errors"
	"net"
	"strings"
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
	// Response headers mean the upstream answered. A reused upstream websocket
	// (execution session) records none, so its failures cannot be told apart.
	if len(logging.GetResponseHeaders(ctx)) > 0 || sessionMetadataString(opts.Metadata, cliproxyexecutor.ExecutionSessionMetadataKey) != "" {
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
	if !isTransientTransportError(err) || isRequestInvalidError(err) || cliproxyexecutor.IsUpstreamWebsocketTurnError(err) {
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
// OAuth credentials never pool.
func authForFreshConnection(auth *Auth) *Auth {
	if auth.ProxyConnectionPool == nil {
		return auth
	}
	fresh := auth.Clone()
	noIdle := 0
	fresh.ProxyConnectionPool.MaxIdleConnsPerHost = &noIdle
	return fresh
}
