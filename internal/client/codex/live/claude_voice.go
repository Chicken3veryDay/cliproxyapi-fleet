package live

import (
	"context"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/gorilla/websocket"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/logging"
	"github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/auth"
	coreexecutor "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/executor"
	log "github.com/sirupsen/logrus"
)

const (
	claudeVoiceBaseURL          = "wss://api.anthropic.com"
	claudeVoiceAttempts         = 8
	claudeVoiceHandshakeTimeout = 10 * time.Second
	claudeVoiceRest             = time.Minute
	claudeVoiceLongestRest      = time.Hour
)

// The only Claude services that can be reached this way, by the name they have here.
var claudeVoicePaths = map[string]string{
	"listen": "/api/ws/speech_to_text/voice_stream",
	"speak":  "/api/ws/text_to_speech/text_stream",
}

// claudeVoiceConnections counts the open connections of each account to each service. Anthropic
// refuses or drops a second one, so they are spread over the accounts.
type claudeVoiceConnections struct {
	mu   sync.Mutex
	open map[string]int
}

// take counts one more connection. Unless evenIfBusy is set, it does not when there is one already.
// The returned function has to be called once the connection is over. It is nil if none was counted.
func (o *claudeVoiceConnections) take(path, authID string, evenIfBusy bool) (release func(), busy bool) {
	key := path + "|" + authID
	o.mu.Lock()
	defer o.mu.Unlock()
	busy = o.open[key] > 0
	if busy && !evenIfBusy {
		return nil, busy
	}
	if o.open == nil {
		o.open = make(map[string]int)
	}
	o.open[key]++
	return sync.OnceFunc(func() {
		o.mu.Lock()
		defer o.mu.Unlock()
		if o.open[key]--; o.open[key] <= 0 {
			delete(o.open, key)
		}
	}), busy
}

// HandleClaudeVoice relays Claude's own speech recognition ("listen") or voice ("speak") through one
// of the Claude OAuth accounts, chosen like for any other request. The messages are Anthropic's own.
func (h *Handler) HandleClaudeVoice(c *gin.Context) {
	path, known := claudeVoicePaths[c.Param("service")]
	if !known {
		writeRealtimeError(c, http.StatusNotFound, "Unknown Claude voice service", "invalid_request_error", "not_found")
		return
	}
	if h == nil || h.authManager == nil {
		writeRealtimeError(c, http.StatusServiceUnavailable, "Claude auth manager unavailable", "server_error", "claude_auth_unavailable")
		return
	}
	if !websocket.IsWebSocketUpgrade(c.Request) {
		c.Header("Upgrade", "websocket")
		writeRealtimeError(c, http.StatusUpgradeRequired, "WebSocket upgrade required", "invalid_request_error", "websocket_upgrade_required")
		return
	}
	ctx := coreexecutor.WithDownstreamWebsocket(context.WithValue(c.Request.Context(), "gin", c))
	upstream, release, status := h.dialClaudeVoice(ctx, c, path)
	if upstream == nil {
		if status > 0 {
			writeRealtimeError(c, status, "Claude voice upstream unavailable", "api_error", "claude_voice_upstream_unavailable")
		}
		return
	}
	defer release()
	closeUpstream := websocketCloseFunc("upstream", upstream)
	defer func() { _ = closeUpstream() }()
	downstream, errUpgrade := sidebandUpgrader.Upgrade(c.Writer, c.Request, nil)
	if errUpgrade != nil {
		return
	}
	closeDownstream := websocketCloseFunc("downstream", downstream)
	defer func() { _ = closeDownstream() }()
	if errRelay := relayWebsockets(downstream, upstream); errRelay != nil && !isNormalWebsocketClose(errRelay) {
		log.WithError(errRelay).Debug("claude voice relay closed")
	}
}

// dialClaudeVoice goes on to the next account when one is refused. That says nothing about whether
// the account can still serve models, so the shared scheduler is not told, and only voice leaves the
// account alone for a while. An account without an open connection to the service goes first. The
// returned function has to be called once the connection is over. Without a connection it returns the
// status to answer with, or 0 when the client has been answered already.
func (h *Handler) dialClaudeVoice(ctx context.Context, c *gin.Context, path string) (*websocket.Conn, func(), int) {
	query := c.Request.URL.Query()
	query.Del("key")
	query.Del("auth_token")
	upstreamURL := h.claudeVoiceBaseURL + path + "?" + query.Encode()
	status := http.StatusServiceUnavailable
	except := make(map[string]struct{}) // Refused just now or a while ago, or busy.
	var busy []string
	looks := 0 // At the busy accounts. One may have become free by the second look.
	for dials := 0; dials < claudeVoiceAttempts; {
		selected, errSelect := h.authManager.SelectAuthByKindExcept(ctx, "claude", "", auth.AuthKindOAuth, coreexecutor.Options{Headers: liveSelectionHeaders(c)}, except)
		if (errSelect != nil || selected == nil) && len(busy) > 0 {
			for _, id := range busy {
				delete(except, id)
			}
			busy = nil
			looks++
			continue
		}
		if errSelect != nil && len(except) == 0 {
			writeSelectionError(c, errSelect)
			return nil, nil, 0
		}
		if errSelect != nil || selected == nil {
			return nil, nil, status
		}
		except[selected.ID] = struct{}{}
		if until, resting := h.claudeVoiceRests.Load(selected.ID); resting && time.Now().Before(until.(time.Time)) {
			continue
		}
		request, errRequest := http.NewRequestWithContext(ctx, http.MethodGet, websocketHTTPURL(upstreamURL), nil)
		if errRequest != nil {
			return nil, nil, http.StatusBadRequest
		}
		if errPrepare := h.authManager.PrepareHttpRequest(ctx, selected, request); errPrepare != nil {
			return nil, nil, http.StatusServiceUnavailable
		}
		request.Header.Set("anthropic-beta", "oauth-2025-04-20")
		request.Header.Set("x-app", "cli")
		if words := strings.TrimSpace(c.GetHeader("x-config-keyterms")); words != "" {
			request.Header.Set("x-config-keyterms", words)
		}
		release, isBusy := h.claudeVoiceOpen.take(path, selected.ID, looks > 1)
		if release == nil {
			busy = append(busy, selected.ID)
			continue
		}
		dials++
		dialer := newProxyAwareSidebandDialer(h.currentConfig(), selected)
		dialer.HandshakeTimeout = claudeVoiceHandshakeTimeout
		upstream, response, errDial := dialer.DialContext(ctx, upstreamURL, request.Header)
		if errDial == nil {
			closeHandshakeBody(response, "claude voice handshake")
			h.claudeVoiceRests.Delete(selected.ID)
			logging.SetGinCPATraceID(c, selected.EnsureIndex())
			return upstream, release, 0
		}
		release()
		if ctx.Err() != nil {
			closeHandshakeBody(response, "claude voice cancelled")
			return nil, nil, 0
		}
		status = http.StatusBadGateway
		rest := claudeVoiceRest
		if response != nil {
			if response.StatusCode >= http.StatusBadRequest {
				status = response.StatusCode
			}
			if seconds, errSeconds := strconv.Atoi(response.Header.Get("Retry-After")); errSeconds == nil && seconds > 0 {
				rest = min(time.Duration(seconds)*time.Second, claudeVoiceLongestRest)
			}
		}
		closeHandshakeBody(response, "claude voice rejected")
		if !isBusy { // Or else the reason may only be its other connection.
			h.claudeVoiceRests.Store(selected.ID, time.Now().Add(rest))
		}
		log.WithField("status", status).Warn("claude voice: an account was refused, trying the next one")
	}
	return nil, nil, status
}
