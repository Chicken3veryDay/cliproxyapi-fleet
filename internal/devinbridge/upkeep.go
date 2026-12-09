package devinbridge

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/MoeForge/moego/ojson"
	log "github.com/sirupsen/logrus"
)

const (
	defaultChromeVersionURL = "https://versionhistory.googleapis.com/v1/chrome/platforms/linux/channels/stable/versions?pageSize=1"
	// userAgentMaxAge is how long a learned User-Agent is used before it is re-read.
	userAgentMaxAge = 24 * time.Hour
	// fallbackUserAgent is used only until the first successful read.
	fallbackUserAgent = "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/158.0.0.0 Safari/537.36"

	uaSourceConfig       = "config"
	uaSourceChrome       = "chrome"
	uaSourceChromeStable = "chrome-stable"
	uaSourceFallback     = "fallback"
)

// userAgent returns the User-Agent for webapp calls: the configured one, else
// the last one learned from Chrome or from the current Chrome stable release.
func (b *Bridge) userAgent() (string, string) {
	if ua := strings.TrimSpace(b.cfg().WebappUserAgent); ua != "" {
		return ua, uaSourceConfig
	}
	if ua, source, _ := b.store.userAgent(); ua != "" {
		return ua, source
	}
	return fallbackUserAgent, uaSourceFallback
}

// ensureUserAgent learns a User-Agent when none has been learned yet (fresh
// state), so the first create does not go out with the built-in value. Call it
// without holding createMu.
func (b *Bridge) ensureUserAgent(ctx context.Context) {
	if _, source := b.userAgent(); source != uaSourceFallback {
		return
	}
	if errUA := b.refreshUserAgent(ctx); errUA != nil {
		log.Warnf("devin bridge: could not learn a User-Agent, using the built-in one: %v", errUA)
	}
}

// refreshUserAgent learns the User-Agent of the Chrome at cdp-url, or builds
// one from the current Chrome stable version when that Chrome is not running.
// It is bounded by cdpTimeout: it runs before creates and must never stall them.
func (b *Bridge) refreshUserAgent(ctx context.Context) error {
	ctx, cancel := context.WithTimeout(ctx, cdpTimeout)
	defer cancel()
	if !strings.EqualFold(strings.TrimSpace(b.cfg().CDPURL), "none") {
		if cdp, errCDP := checkCDPURL(b.cfg().EffectiveCDPURL()); errCDP == nil {
			ua, errChrome := chromeUserAgent(ctx, b.direct, cdp)
			if errChrome == nil {
				b.store.setUserAgent(ua, uaSourceChrome, b.now())
				return nil
			}
			log.Debugf("devin bridge: User-Agent from Chrome unavailable: %v", errChrome)
		}
	}
	major, errStable := b.chromeStableMajor(ctx)
	if errStable != nil {
		return fmt.Errorf("read Chrome version: %w", errStable)
	}
	ua := fmt.Sprintf("Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/%s.0.0.0 Safari/537.36", major)
	b.store.setUserAgent(ua, uaSourceChromeStable, b.now())
	return nil
}

// chromeUserAgent reads the browser's own User-Agent from /json/version.
func chromeUserAgent(ctx context.Context, client *http.Client, cdp *url.URL) (string, error) {
	body, errGet := getBody(ctx, client, strings.TrimRight(cdp.String(), "/")+"/json/version")
	if errGet != nil {
		return "", errGet
	}
	ua := strings.TrimSpace(ojson.GetBytes(body, "User-Agent").String())
	if !strings.Contains(ua, "Chrome/") {
		return "", fmt.Errorf("no Chrome User-Agent in /json/version")
	}
	// A headless Chrome reports itself; the webapp sees a normal browser.
	return strings.Replace(ua, "HeadlessChrome/", "Chrome/", 1), nil
}

// chromeStableMajor returns the major version of the newest Chrome stable release.
func (b *Bridge) chromeStableMajor(ctx context.Context) (string, error) {
	body, errGet := getBody(ctx, b.httpClient(), b.chromeVersionURL)
	if errGet != nil {
		return "", errGet
	}
	version := ojson.GetBytes(body, "versions.0.version").String()
	major, _, _ := strings.Cut(version, ".")
	if major == "" || strings.Trim(major, "0123456789") != "" {
		return "", fmt.Errorf("unexpected Chrome version %q", version)
	}
	return major, nil
}

func getBody(ctx context.Context, client *http.Client, url string) ([]byte, error) {
	req, errReq := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if errReq != nil {
		return nil, errReq
	}
	resp, errDo := client.Do(req)
	if errDo != nil {
		return nil, errDo
	}
	defer func() {
		if errClose := resp.Body.Close(); errClose != nil {
			log.WithError(errClose).Debug("devin bridge: close body")
		}
	}()
	data, errRead := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if errRead != nil {
		return nil, errRead
	}
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("GET %s returned %d", url, resp.StatusCode)
	}
	return data, nil
}

func (b *Bridge) maintenanceLoop() {
	defer b.wg.Done()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() {
		<-b.done
		cancel()
	}()
	ticker := time.NewTicker(b.maintenanceInterval)
	defer ticker.Stop()
	for {
		b.maintain(ctx)
		select {
		case <-b.done:
			return
		case <-ticker.C:
		}
	}
}

// maintain keeps the bridge from drifting: it re-reads a User-Agent older
// than a day, drops expired failed tickets, and when the webapp rejects the
// token it pulls a fresh one from Chrome before a create needs it.
func (b *Bridge) maintain(ctx context.Context) {
	if !b.cfg().Enabled {
		return
	}
	b.pruneFailedTickets()
	if strings.TrimSpace(b.cfg().WebappUserAgent) == "" {
		if _, source, at := b.store.userAgent(); source == "" || b.now().Sub(at) >= userAgentMaxAge {
			if errUA := b.refreshUserAgent(ctx); errUA != nil {
				current, _ := b.userAgent()
				log.Warnf("devin bridge: User-Agent refresh failed, keeping %q: %v", current, errUA)
			}
		}
	}
	if len(b.cfg().ActiveOrgs()) == 0 {
		return
	}
	b.webapp.invalidate()
	status, _ := b.probeWebapp(ctx)
	if status != webappStatusExpired && status != webappStatusUnavailable {
		return
	}
	current, _ := b.webappToken()
	if _, errRefresh := b.refreshToken(ctx, current, true); errRefresh != nil {
		log.Warnf("devin bridge: webapp token is %s and refresh from Chrome failed: %v", status, errRefresh)
		return
	}
	b.webapp.invalidate()
	b.probeWebapp(ctx)
}

// pruneFailedTickets drops failed tickets older than failed-ticket-ttl.
func (b *Bridge) pruneFailedTickets() {
	ttl := b.cfg().EffectiveFailedTicketTTL()
	if ttl <= 0 {
		return
	}
	if n := b.store.pruneFailed(b.now().Add(-ttl)); n > 0 {
		log.Infof("devin bridge: dropped %d failed ticket(s) older than %s", n, ttl)
	}
}
