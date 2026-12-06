package helps

import (
	"strconv"
	"strings"
	"time"

	"github.com/MoeForge/moego/regexp"
)

// DevinQuotaPeriod identifies an account-wide Devin usage quota window.
type DevinQuotaPeriod int

const (
	// DevinQuotaPeriodNone means the error is not an account-wide
	// daily/weekly usage quota exhaustion.
	DevinQuotaPeriodNone DevinQuotaPeriod = iota
	// DevinQuotaPeriodDaily marks daily usage quota exhaustion.
	DevinQuotaPeriodDaily
	// DevinQuotaPeriodWeekly marks weekly usage quota exhaustion.
	DevinQuotaPeriodWeekly
)

// devinQuotaResetMaxDelay bounds how far in the future an observed quota
// reset timestamp may lie before it is treated as unusable. A weekly window
// plus slack covers a just-rolled-over observation; anything further out is
// implausible for a daily/weekly quota and must not pin the credential.
const devinQuotaResetMaxDelay = 8 * 24 * time.Hour

// DevinUsageQuotaExhaustionPeriod reports whether the upstream error
// message explicitly says the account-wide daily or weekly usage quota has
// been exhausted (issue #6690). Matching is deliberately narrow: the period
// word, "quota", and "exhausted" must all be present, so monthly ACU
// messages, generic rate limits, and transient capacity errors never match
// and stay on the short per-model backoff path. If the message somehow
// names both periods, weekly wins because it is the longer window.
func DevinUsageQuotaExhaustionPeriod(message string) DevinQuotaPeriod {
	lower := strings.ToLower(message)
	if !strings.Contains(lower, "quota") || !strings.Contains(lower, "exhausted") {
		return DevinQuotaPeriodNone
	}
	if strings.Contains(lower, "weekly") {
		return DevinQuotaPeriodWeekly
	}
	if strings.Contains(lower, "daily") {
		return DevinQuotaPeriodDaily
	}
	return DevinQuotaPeriodNone
}

// DevinQuotaRetryAfter converts an observed quota reset timestamp (stored
// in auth Quota.Signals by the executor's Refresh path) into a retry delay.
// It returns nil unless the signal parses and is strictly in the future
// within a plausible daily/weekly horizon, in which case the caller should
// leave the cooldown duration to the conductor's credential backoff.
func DevinQuotaRetryAfter(resetAtSignal string, now time.Time) *time.Duration {
	resetAt, errParse := time.Parse(time.RFC3339, strings.TrimSpace(resetAtSignal))
	if errParse != nil {
		return nil
	}
	delay := resetAt.Sub(now)
	if delay <= 0 || delay > devinQuotaResetMaxDelay {
		return nil
	}
	return &delay
}

// devinLimitResetIn and devinLimitResetAt match the reset hint Devin appends to
// a rate-limit refusal such as "Reached free model rate limit. ... Your limit
// will reset in 7 minutes (at 01:11 UTC)." or "... (at Dec 6 00:06 UTC)."
var (
	devinLimitResetIn = regexp.MustCompile(`(?i)limit will reset in (\d+) (second|minute|hour)s?\b`)
	devinLimitResetAt = regexp.MustCompile(`(?i)\(at (?:([A-Z][a-z]{2}) (\d{1,2}) )?(\d{1,2}):(\d{2}) UTC\)`)
)

// devinLimitResetMaxDelay bounds a parsed rate-limit reset; the free-model
// window is minutes long, so anything beyond a day is a misparse.
const devinLimitResetMaxDelay = 24 * time.Hour

// DevinRateLimitResetAfter returns how long until a Devin rate limit resets,
// from the "Your limit will reset in N unit (at HH:MM UTC)" hint, or nil when
// the message carries no usable hint.
//
// Observed on live traffic, Devin rounds the relative figure down ("7 minutes"
// while 7m50s remain) and the absolute time lands about a minute after the real
// reset. So the wait is the relative figure rounded up to the next whole unit,
// shortened to the absolute time when that falls inside the same unit.
func DevinRateLimitResetAfter(message string, now time.Time) *time.Duration {
	var low, high time.Duration
	if m := devinLimitResetIn.FindStringSubmatch(message); m != nil {
		if n, errParse := strconv.Atoi(m[1]); errParse == nil {
			unit := time.Second
			switch strings.ToLower(m[2]) {
			case "minute":
				unit = time.Minute
			case "hour":
				unit = time.Hour
			}
			low = time.Duration(n) * unit
			high = low
			if unit > time.Second {
				high += unit
			}
		}
	}
	if at, ok := devinLimitResetAtTime(message, now); ok {
		d := at.Sub(now)
		switch {
		case high == 0:
			high = d
		case d > low && d < high:
			high = d
		}
	}
	if high <= 0 || high > devinLimitResetMaxDelay {
		return nil
	}
	return &high
}

// devinLimitResetAtTime resolves the "(at [Mon D ]HH:MM UTC)" hint to the next
// matching instant at or after now minus one minute (the hint has minute
// precision, so a reset in the current minute is still "now").
func devinLimitResetAtTime(message string, now time.Time) (time.Time, bool) {
	m := devinLimitResetAt.FindStringSubmatch(message)
	if m == nil {
		return time.Time{}, false
	}
	hour, errHour := strconv.Atoi(m[3])
	minute, errMinute := strconv.Atoi(m[4])
	if errHour != nil || errMinute != nil || hour > 23 || minute > 59 {
		return time.Time{}, false
	}
	now = now.UTC()
	floor := now.Add(-time.Minute)
	if m[1] != "" {
		month, errMonth := time.Parse("Jan", m[1])
		day, errDay := strconv.Atoi(m[2])
		if errMonth != nil || errDay != nil {
			return time.Time{}, false
		}
		for _, year := range []int{now.Year(), now.Year() + 1} {
			at := time.Date(year, month.Month(), day, hour, minute, 0, 0, time.UTC)
			if !at.Before(floor) {
				return at, true
			}
		}
		return time.Time{}, false
	}
	at := time.Date(now.Year(), now.Month(), now.Day(), hour, minute, 0, 0, time.UTC)
	if at.Before(floor) {
		at = at.Add(24 * time.Hour)
	}
	return at, true
}
