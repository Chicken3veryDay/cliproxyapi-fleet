package live

import (
	"context"
	"net/http"
	"strings"

	"github.com/gin-gonic/gin"
	"github.com/gorilla/websocket"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/clienterror"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/logging"
	"github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/auth"
	coreexecutor "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/executor"
	log "github.com/sirupsen/logrus"
)

const claudeVoiceBaseURL = "wss://api.anthropic.com"

// The only Claude services that can be reached this way, by the name they have here.
var claudeVoicePaths = map[string]string{
	"listen": "/api/ws/speech_to_text/voice_stream",
	"speak":  "/api/ws/text_to_speech/text_stream",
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
	selected, errSelect := h.authManager.SelectAuthByKind(ctx, "claude", "", auth.AuthKindOAuth, coreexecutor.Options{Headers: liveSelectionHeaders(c)})
	if errSelect != nil {
		writeSelectionError(c, errSelect)
		return
	}
	if selected == nil {
		writeRealtimeError(c, http.StatusServiceUnavailable, "Claude auth unavailable", "server_error", "claude_auth_unavailable")
		return
	}
	logging.SetGinCPATraceID(c, selected.EnsureIndex())

	query := c.Request.URL.Query()
	query.Del("key")
	query.Del("auth_token")
	upstreamURL := h.claudeVoiceBaseURL + path + "?" + query.Encode()
	request, errRequest := http.NewRequestWithContext(ctx, http.MethodGet, websocketHTTPURL(upstreamURL), nil)
	if errRequest != nil {
		writeRealtimeError(c, http.StatusBadRequest, "Invalid Claude voice request", "invalid_request_error", "invalid_request")
		return
	}
	if errPrepare := h.authManager.PrepareHttpRequest(ctx, selected, request); errPrepare != nil {
		writeRealtimeError(c, http.StatusServiceUnavailable, "Claude auth unavailable", "server_error", "claude_auth_unavailable")
		return
	}
	request.Header.Set("anthropic-beta", "oauth-2025-04-20")
	request.Header.Set("x-app", "cli")
	if words := strings.TrimSpace(c.GetHeader("x-config-keyterms")); words != "" {
		request.Header.Set("x-config-keyterms", words)
	}

	upstream, response, errDial := newProxyAwareSidebandDialer(h.currentConfig(), selected).DialContext(ctx, upstreamURL, request.Header)
	if errDial != nil {
		status := clienterror.HTTPStatusFromErrorOr(errDial, http.StatusBadGateway)
		if response != nil && response.StatusCode > 0 {
			status = response.StatusCode
		}
		closeHandshakeBody(response, "claude voice rejected")
		log.WithField("status", status).Warnf("claude voice %s: upstream handshake failed", c.Param("service"))
		writeRealtimeError(c, status, "Claude voice upstream unavailable", "api_error", "claude_voice_upstream_unavailable")
		return
	}
	closeHandshakeBody(response, "claude voice handshake")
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
