package auth

import (
	"context"
	"net/http"
	"strings"
	"time"

	log "github.com/sirupsen/logrus"
)

// followerTokenReplaceWait bounds how long a request on a follower hub waits for
// the access token that replaced one the refresher hub revoked. A follower holds
// an OAuth grant without its refresh token (only one hub may refresh a rotating
// grant), and the provider revokes the old access token the moment the refresher
// refreshes. The new token reaches the follower's auth file within seconds
// (pushed) or at most a minute (polled); the bound covers the poll.
var followerTokenReplaceWait = 90 * time.Second

// isReplacedOAuthTokenError reports a 401 that says the access token itself was
// superseded, which a follower cures by loading the replacement, as opposed to a
// credential that is no longer valid at all.
func isReplacedOAuthTokenError(err error) bool {
	if err == nil {
		return false
	}
	text := strings.ToLower(err.Error())
	return strings.Contains(text, "oauth access token has been revoked") ||
		strings.Contains(text, "oauth token has expired")
}

// waitForReplacedAccessToken waits until the manager holds an access token for
// authID other than failedToken (the auth-file watcher publishes the follower's
// copy through Update, which notifies watchers) and returns that auth. It returns
// nil when the wait ends first, the request ends, or the credential is removed
// or disabled.
func (m *Manager) waitForReplacedAccessToken(ctx context.Context, auth *Auth, failedToken string, clientHeaders ...http.Header) *Auth {
	if followerTokenReplaceWait <= 0 {
		return nil
	}
	// Subscribe before the first look so a replacement landing in between is not missed.
	changes, stop := m.WatchAuthChanges(auth.ID)
	defer stop()
	timer := time.NewTimer(followerTokenReplaceWait)
	defer timer.Stop()
	started := time.Now()
	logged := false
	for {
		current, ok := m.GetByID(auth.ID)
		if !ok || current == nil || current.Disabled || current.Status == StatusDisabled {
			return nil
		}
		if token := authAccessTokenForRequest(ctx, current, clientHeaders...); token != "" && token != failedToken {
			if logged {
				log.Infof("%s (%s): replaced access token arrived after %s; retrying", auth.Provider, auth.ID, time.Since(started).Round(time.Millisecond))
			}
			return current
		}
		if !logged {
			log.Infof("%s (%s): access token was revoked by its refresher; waiting up to %s for the replacement", auth.Provider, auth.ID, followerTokenReplaceWait)
			logged = true
		}
		select {
		case <-ctx.Done():
			return nil
		case <-timer.C:
			log.Warnf("%s (%s): no replaced access token within %s", auth.Provider, auth.ID, followerTokenReplaceWait)
			return nil
		case _, open := <-changes:
			if !open {
				return nil
			}
		}
	}
}
