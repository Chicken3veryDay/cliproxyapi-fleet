package devinbridge

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/MoeForge/moego/json"
	"github.com/MoeForge/moego/ojson"
	"github.com/gorilla/websocket"
	log "github.com/sirupsen/logrus"
)

const (
	// cdpTimeout bounds the whole token refresh; this is credential acquisition.
	cdpTimeout = 15 * time.Second
	// refreshCoalesceWindow lets refreshes that arrive together share one Chrome read.
	refreshCoalesceWindow = 10 * time.Second
	// manualRefreshCooldown spaces out POST /v1/devin/refresh-token calls.
	manualRefreshCooldown = 30 * time.Second
)

// ManualRefresh is the refresh-token route: at most one Chrome read per cooldown.
func (b *Bridge) ManualRefresh(ctx context.Context) *apiError {
	b.manualMu.Lock()
	if wait := b.lastManual.Add(manualRefreshCooldown).Sub(b.now()); !b.lastManual.IsZero() && wait > 0 {
		b.manualMu.Unlock()
		e := newAPIError(http.StatusTooManyRequests, fmt.Sprintf("token was refreshed moments ago; try again in %s", wait.Round(time.Second)))
		e.RetryAfter = wait
		return e
	}
	b.lastManual = b.now()
	b.manualMu.Unlock()
	if _, errRefresh := b.refreshToken(ctx, "", false); errRefresh != nil {
		return newAPIError(http.StatusBadGateway, errRefresh.Error())
	}
	return nil
}

type cdpTarget struct {
	Type                 string `json:"type"`
	URL                  string `json:"url"`
	WebSocketDebuggerURL string `json:"webSocketDebuggerUrl"`
}

// RefreshToken pulls a fresh auth1 token out of localStorage["auth1_session"]
// of a Chrome tab on app.devin.ai over the DevTools protocol, then stores it.
func (b *Bridge) RefreshToken(ctx context.Context) (string, error) {
	return b.refreshToken(ctx, "", true)
}

// refreshToken reads a token from Chrome. With coalesce, a caller that queued
// up behind another refresh reuses its result, unless that result is rejected,
// the token the caller just saw Devin turn down.
func (b *Bridge) refreshToken(ctx context.Context, rejected string, coalesce bool) (string, error) {
	b.refreshMu.Lock()
	defer b.refreshMu.Unlock()
	if token, at := b.store.webappToken(); coalesce && token != "" && token != rejected && !at.IsZero() && b.now().Sub(at) < refreshCoalesceWindow {
		return token, nil
	}
	ctx, cancel := context.WithTimeout(ctx, cdpTimeout)
	defer cancel()
	cfg := b.cfg()
	appHost := ""
	if u, errParse := url.Parse(cfg.EffectiveWebappBaseURL()); errParse == nil {
		appHost = strings.ToLower(u.Hostname())
	}
	var (
		token    string
		source   string
		cdp      *url.URL
		cdpErr   error
		localErr error
	)
	if !strings.EqualFold(strings.TrimSpace(cfg.CDPURL), "none") {
		var errCDP error
		cdp, errCDP = checkCDPURL(cfg.EffectiveCDPURL())
		if errCDP != nil {
			cdpErr = errCDP
		} else {
			tok, errFetch := fetchTokenFromChrome(ctx, b.direct, cdp, appHost)
			if errFetch == nil && tok != "" {
				token = tok
				source = "Chrome"
			} else {
				cdpErr = errFetch
			}
		}
	}
	if token == "" && strings.TrimSpace(cfg.LocalStorageDir) != "" {
		tok, errLocal := fetchTokenFromLocalStorage(cfg.LocalStorageDir, appHost)
		if errLocal == nil && tok != "" {
			token = tok
			source = "browser local storage"
		} else {
			localErr = errLocal
		}
	}
	if token == "" {
		if localErr != nil && cdpErr != nil {
			return "", fmt.Errorf("%v; %v", cdpErr, localErr)
		}
		if localErr != nil {
			return "", localErr
		}
		if cdpErr != nil {
			return "", cdpErr
		}
		return "", errors.New("no token refresh source configured (cdp-url is none and local-storage-dir is empty)")
	}
	b.store.setWebappToken(token, b.now())
	b.webapp.set(webappStatusUnknown, "", time.Time{})
	// Send the User-Agent of the browser the token came from when Chrome CDP answered.
	if cdp != nil {
		if ua, errUA := chromeUserAgent(ctx, b.direct, cdp); errUA == nil {
			b.store.setUserAgent(ua, uaSourceChrome, b.now())
		}
	}
	log.Infof("devin bridge: webapp token refreshed from %s", source)
	return token, nil
}

// isDevinAppPage reports whether a tab is on the Devin webapp itself: https
// and exactly app.devin.ai (or the configured webapp host). localStorage is
// per site, so a token from any other tab would belong to someone else.
func isDevinAppPage(raw, appHost string) bool {
	u, errParse := url.Parse(raw)
	if errParse != nil || u.Scheme != "https" {
		return false
	}
	host := strings.ToLower(u.Hostname())
	return host == "app.devin.ai" || (appHost != "" && host == appHost)
}

func fetchTokenFromChrome(ctx context.Context, client *http.Client, cdp *url.URL, appHost string) (string, error) {
	cdpURL := strings.TrimRight(cdp.String(), "/")
	req, errReq := http.NewRequestWithContext(ctx, http.MethodGet, cdpURL+"/json", nil)
	if errReq != nil {
		return "", fmt.Errorf("cdp: %w", errReq)
	}
	resp, errDo := client.Do(req)
	if errDo != nil {
		return "", fmt.Errorf("cdp: Chrome DevTools not reachable at %s: %w", cdpURL, errDo)
	}
	data, errRead := io.ReadAll(io.LimitReader(resp.Body, 4<<20))
	if errClose := resp.Body.Close(); errClose != nil {
		log.WithError(errClose).Debug("devin bridge: close cdp body")
	}
	if errRead != nil {
		return "", fmt.Errorf("cdp: read targets: %w", errRead)
	}
	if resp.StatusCode != http.StatusOK {
		return "", fmt.Errorf("cdp: list targets returned %d", resp.StatusCode)
	}
	var targets []cdpTarget
	if errDecode := json.Unmarshal(data, &targets); errDecode != nil {
		return "", fmt.Errorf("cdp: decode targets: %w", errDecode)
	}
	var lastErr error
	for _, t := range targets {
		if t.Type != "page" || !isDevinAppPage(t.URL, appHost) || t.WebSocketDebuggerURL == "" {
			continue
		}
		wsURL, errWS := pinWebSocketURL(t.WebSocketDebuggerURL, cdp)
		if errWS != nil {
			lastErr = errWS
			continue
		}
		raw, errEval := cdpEvaluate(ctx, wsURL, "localStorage.getItem('auth1_session')")
		if errEval != nil {
			lastErr = errEval
			continue
		}
		if token := parseAuth1(raw); token != "" {
			return token, nil
		}
	}
	if lastErr != nil {
		return "", fmt.Errorf("cdp: no auth1_session found: %w", lastErr)
	}
	return "", errors.New("cdp: no auth1_session in any app.devin.ai tab; log in to app.devin.ai in Chrome")
}

// pinWebSocketURL keeps the target's path but always connects to the
// configured DevTools host, so a target list cannot send the bridge elsewhere.
func pinWebSocketURL(raw string, cdp *url.URL) (string, error) {
	ws, errParse := url.Parse(raw)
	if errParse != nil || (ws.Scheme != "ws" && ws.Scheme != "wss") || !strings.HasPrefix(ws.Path, "/devtools/") {
		return "", fmt.Errorf("cdp: unexpected debugger URL %q", raw)
	}
	if strings.Contains(ws.Path, "..") || strings.Contains(ws.RawPath, "..") {
		return "", fmt.Errorf("cdp: unexpected debugger URL %q", raw)
	}
	ws.Scheme = "ws"
	ws.Host = cdp.Host
	ws.User, ws.RawQuery, ws.Fragment = nil, "", ""
	return ws.String(), nil
}

// parseAuth1 accepts the stored value as a bare token, a quoted token or a
// JSON object with a "token" field.
func parseAuth1(raw string) string {
	v := strings.Trim(strings.TrimSpace(raw), `"`)
	if strings.HasPrefix(v, "{") {
		v = ojson.Get(v, "token").String()
	}
	if strings.HasPrefix(v, "auth1_") {
		return v
	}
	return ""
}

func cdpEvaluate(ctx context.Context, wsURL, expression string) (string, error) {
	// A zero Dialer never uses a proxy: DevTools is on this machine.
	dialer := websocket.Dialer{}
	conn, resp, errDial := dialer.DialContext(ctx, wsURL, nil)
	if resp != nil && resp.Body != nil {
		if errClose := resp.Body.Close(); errClose != nil {
			log.WithError(errClose).Debug("devin bridge: close cdp handshake body")
		}
	}
	if errDial != nil {
		return "", fmt.Errorf("cdp: connect: %w", errDial)
	}
	defer func() {
		if errClose := conn.Close(); errClose != nil {
			log.WithError(errClose).Debug("devin bridge: close cdp websocket")
		}
	}()
	if deadline, ok := ctx.Deadline(); ok {
		_ = conn.SetReadDeadline(deadline)
		_ = conn.SetWriteDeadline(deadline)
	}
	const msgID = 1
	request := map[string]any{
		"id":     msgID,
		"method": "Runtime.evaluate",
		"params": map[string]any{"expression": expression, "returnByValue": true},
	}
	encoded, errEncode := json.Marshal(request)
	if errEncode != nil {
		return "", fmt.Errorf("cdp: encode: %w", errEncode)
	}
	if errWrite := conn.WriteMessage(websocket.TextMessage, encoded); errWrite != nil {
		return "", fmt.Errorf("cdp: send: %w", errWrite)
	}
	for {
		msgType, payload, errRead := conn.ReadMessage()
		if errRead != nil {
			return "", fmt.Errorf("cdp: read: %w", errRead)
		}
		if msgType != websocket.TextMessage {
			continue
		}
		msg := ojson.ParseBytes(payload)
		if msg.Get("id").Int() != msgID {
			continue
		}
		if e := msg.Get("error"); e.Exists() {
			return "", fmt.Errorf("cdp: evaluate: %s", e.Get("message").String())
		}
		return msg.Get("result.result.value").String(), nil
	}
}
