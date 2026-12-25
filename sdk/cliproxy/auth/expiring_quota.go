package auth

import "time"

const (
	// expiringQuotaMinLeft: closer to the reset than this, too little can still be
	// spent to repay rebuilding a session's prompt cache.
	expiringQuotaMinLeft = time.Hour
	// expiringQuotaMaxLongUsed: with less than a tenth of the long window left, a move is not worthwhile.
	expiringQuotaMaxLongUsed = 0.90
	// expiringQuotaMaxShortUsed leaves short-window room, so moved sessions do not
	// exhaust the target at once and get sent back with a cold cache.
	expiringQuotaMaxShortUsed = 0.50
)

// expiringQuotaTarget returns the Claude subscription a session bound to bound
// should move to because that account's long-window quota resets within the given
// duration with quota left, or nil to stay. The earliest reset wins.
//
// A session never leaves an account whose own quota is expiring, so it moves at
// most once per reset unless the target runs out of quota. An unknown long window
// never causes a move.
func expiringQuotaTarget(bound *Auth, available []*Auth, within time.Duration, now time.Time) *Auth {
	if within <= 0 || !isClaudeSubscription(bound) {
		return nil
	}
	deadline := now.Add(within)
	if !bound.Quota.resetWindows.long.at.After(deadline) {
		return nil
	}
	var target *Auth
	for _, auth := range available {
		if auth == nil || auth.ID == bound.ID || !isClaudeSubscription(auth) || authPriority(auth) < authPriority(bound) {
			continue
		}
		long, short := auth.Quota.resetWindows.long, auth.Quota.resetWindows.short
		if !long.usedKnown || long.at.After(deadline) || long.at.Before(now.Add(expiringQuotaMinLeft)) ||
			long.used > expiringQuotaMaxLongUsed {
			continue
		}
		// Both windows come from the same response, so a known long window without a short one
		// means the subscription has no short limit.
		if short.at.After(now) && (!short.usedKnown || short.used >= expiringQuotaMaxShortUsed) {
			continue
		}
		if target == nil || long.at.Before(target.Quota.resetWindows.long.at) ||
			(long.at.Equal(target.Quota.resetWindows.long.at) && auth.ID < target.ID) {
			target = auth
		}
	}
	return target
}

func isClaudeSubscription(auth *Auth) bool {
	return isSubscriptionTier(auth) && executorKeyFromAuth(auth) == "claude"
}
