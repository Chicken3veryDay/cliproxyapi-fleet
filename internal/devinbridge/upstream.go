package devinbridge

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	"github.com/MoeForge/moego/json"
	log "github.com/sirupsen/logrus"
)

const (
	defaultRetryAttempts = 3
	defaultRetryBackoff  = 2 * time.Second
	maxUpstreamBodyBytes = 16 << 20
)

// upstreamResponse is one finished upstream call. Status is 0 when no HTTP
// response was received (network error).
type upstreamResponse struct {
	Status int
	Body   []byte
	Err    error
}

func (r upstreamResponse) ok() bool { return r.Status >= 200 && r.Status < 300 }

// maxEchoBytes caps how much of an upstream body is echoed in errors and logs.
const maxEchoBytes = 300

// detail is a short human-readable description of a failed call, with
// anything that looks like a credential removed.
func (r upstreamResponse) detail() string {
	if r.Err != nil {
		return "network error: " + redactSecrets(r.Err.Error())
	}
	return fmt.Sprintf("upstream status %d: %s", r.Status, redactSecrets(truncateBytes(bytes.TrimSpace(r.Body), maxEchoBytes)))
}

// short is detail without the body.
func (r upstreamResponse) short() string {
	if r.Err != nil {
		return "a network error"
	}
	return fmt.Sprintf("status %d", r.Status)
}

func truncateBytes(b []byte, n int) string {
	if len(b) > n {
		b = b[:n]
	}
	return string(b)
}

// secretPrefixes start Devin credentials: browser tokens, API keys and CLI session tokens.
var secretPrefixes = []string{"auth1_", "apk_user_", "apk_", "devin-session-token$", "Bearer "}

// redactSecrets replaces each credential-looking run of text with a marker.
func redactSecrets(s string) string {
	for _, prefix := range secretPrefixes {
		var out strings.Builder
		rest := s
		for {
			i := strings.Index(rest, prefix)
			if i < 0 {
				out.WriteString(rest)
				break
			}
			out.WriteString(rest[:i])
			j := i + len(prefix)
			for j < len(rest) && isTokenByte(rest[j]) {
				j++
			}
			if j == i+len(prefix) {
				out.WriteString(prefix)
			} else {
				out.WriteString(prefix + "[redacted]")
			}
			rest = rest[j:]
		}
		s = out.String()
	}
	return s
}

func isTokenByte(c byte) bool {
	return c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9' || c == '_' || c == '-' || c == '.' || c == '$' || c == '+' || c == '/' || c == '='
}

// call sends one request and retries network errors and 5xx responses with
// exponential backoff (backoff, 2*backoff, ...). The same body is resent on
// every attempt, so callers must make retried requests idempotent.
func (b *Bridge) call(ctx context.Context, method, url string, header http.Header, body []byte, attempts int) upstreamResponse {
	if attempts < 1 {
		attempts = 1
	}
	if header.Get("Authorization") != "" {
		if errSecure := checkSecureEndpoint(url); errSecure != nil {
			return upstreamResponse{Err: errSecure}
		}
	}
	var last upstreamResponse
	for attempt := 0; attempt < attempts; attempt++ {
		last = b.callOnce(ctx, method, url, header, body)
		if last.Err == nil && last.Status < 500 {
			return last
		}
		if ctx.Err() != nil || attempt == attempts-1 {
			return last
		}
		delay := b.retryBackoff << attempt
		log.WithFields(log.Fields{"method": method, "url": url, "attempt": attempt + 1}).
			Warnf("devin bridge: upstream call failed (%s), retrying in %s", last.detail(), delay)
		if !b.sleep(ctx, delay) {
			return last
		}
	}
	return last
}

func (b *Bridge) callOnce(ctx context.Context, method, url string, header http.Header, body []byte) upstreamResponse {
	var reader io.Reader
	if body != nil {
		reader = bytes.NewReader(body)
	}
	req, errReq := http.NewRequestWithContext(ctx, method, url, reader)
	if errReq != nil {
		return upstreamResponse{Err: errReq}
	}
	for k, v := range header {
		req.Header[k] = v
	}
	resp, errDo := b.httpClient().Do(req)
	if errDo != nil {
		return upstreamResponse{Err: errDo}
	}
	defer func() {
		if errClose := resp.Body.Close(); errClose != nil {
			log.WithError(errClose).Debug("devin bridge: close upstream body")
		}
	}()
	data, errRead := io.ReadAll(io.LimitReader(resp.Body, maxUpstreamBodyBytes))
	if errRead != nil {
		return upstreamResponse{Status: resp.StatusCode, Err: fmt.Errorf("read body: %w", errRead)}
	}
	return upstreamResponse{Status: resp.StatusCode, Body: data}
}

// sleep waits d or until ctx or the bridge is done. It reports whether the full wait elapsed.
func (b *Bridge) sleep(ctx context.Context, d time.Duration) bool {
	if d <= 0 {
		return true
	}
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-timer.C:
		return true
	case <-ctx.Done():
		return false
	case <-b.done:
		return false
	}
}

// v1 calls the Devin v1 API with one org's key.
func (b *Bridge) v1(ctx context.Context, apiKey, method, path string, payload any, attempts int) upstreamResponse {
	header := http.Header{}
	header.Set("Authorization", "Bearer "+apiKey)
	header.Set("Accept", "application/json")
	var body []byte
	if payload != nil {
		encoded, errMarshal := json.Marshal(payload)
		if errMarshal != nil {
			return upstreamResponse{Err: fmt.Errorf("encode request: %w", errMarshal)}
		}
		body = encoded
		header.Set("Content-Type", "application/json")
	}
	return b.call(ctx, method, b.cfg().EffectiveBaseURL()+path, header, body, attempts)
}
