package auth

import (
	"context"
	"net/http"
	"strings"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v8/internal/registry"
)

// Devin's free-model rate limit ("Reached free model rate limit ... Your limit
// will reset in N minutes") is one window per Devin user: a refusal on one SWE
// model means every SWE model on every login (org) of that user is refused
// until the same reset, as observed on live traffic. Metered models are outside
// that window and keep serving.

func isDevinFreeModelRateLimitMessage(text string) bool {
	return strings.Contains(strings.ToLower(text), "free model rate limit")
}

// isDevinFreeSWEModel reports whether a Devin model ID (with or without the
// "devin/" prefix or a thinking suffix) belongs to the free SWE family.
func isDevinFreeSWEModel(model string) bool {
	key := strings.ToLower(canonicalModelKey(model))
	if i := strings.LastIndex(key, "/"); i >= 0 {
		key = key[i+1:]
	}
	return strings.HasPrefix(key, "swe-")
}

func devinUserID(auth *Auth) string {
	if auth == nil {
		return ""
	}
	if id := strings.TrimSpace(auth.Attributes["user_id"]); id != "" {
		return id
	}
	if id, ok := auth.Metadata["user_id"].(string); ok {
		return strings.TrimSpace(id)
	}
	return ""
}

// propagateDevinUserFreeLimitCooldown copies a free-model rate-limit cooldown
// just recorded for (source, modelKey) onto every registered SWE model of every
// Devin login of the same user, including the source's other SWE models. It
// runs after markResult released the source's locks and takes each login's
// locks in turn, so concurrent refusals on two logins cannot deadlock.
func (m *Manager) propagateDevinUserFreeLimitCooldown(ctx context.Context, result Result, source *Auth, modelKey string, now time.Time) {
	if m == nil || source == nil || result.Success || result.Error == nil ||
		!strings.EqualFold(strings.TrimSpace(source.Provider), "devin") ||
		statusCodeFromResult(result.Error) != http.StatusTooManyRequests ||
		!isDevinFreeModelRateLimitMessage(result.Error.Message) {
		return
	}
	sourceState := existingModelState(source, modelKey)
	if sourceState == nil || !sourceState.NextRetryAfter.After(now) {
		return
	}
	deadline := sourceState.NextRetryAfter
	lastErr := cloneError(sourceState.LastError)
	if lastErr == nil {
		lastErr = cloneError(result.Error)
	}
	userID := devinUserID(source)
	m.coolDevinUser(ctx, userID, source.ID, deadline, lastErr, now)
	if userID != "" && lastErr != nil {
		m.noteDevinFreeze(DevinFreeze{User: userID, Until: deadline, Message: lastErr.Message}, now)
	}
}

// coolDevinUser cools every registered SWE model of every Devin login of
// userID (and of sourceID, which may have no user) until deadline. It returns
// how many logins it found.
func (m *Manager) coolDevinUser(ctx context.Context, userID, sourceID string, deadline time.Time, lastErr *Error, now time.Time) int {
	m.mu.RLock()
	targets := make([]string, 0, 4)
	for id, candidate := range m.auths {
		if candidate == nil || !strings.EqualFold(strings.TrimSpace(candidate.Provider), "devin") {
			continue
		}
		if (sourceID != "" && id == sourceID) || (userID != "" && devinUserID(candidate) == userID) {
			targets = append(targets, id)
		}
	}
	m.mu.RUnlock()

	cooled := false
	for _, id := range targets {
		var models []string
		for _, model := range modelsForRegisteredAuth(id) {
			if isDevinFreeSWEModel(model) {
				models = append(models, model)
			}
		}
		if len(models) == 0 {
			continue
		}
		snapshot, changed := m.applyDevinUserFreeLimitCooldown(ctx, id, models, deadline, lastErr, now)
		if snapshot == nil || len(changed) == 0 {
			continue
		}
		cooled = true
		if m.scheduler != nil {
			m.scheduler.upsertAuthResult(snapshot, changed, false)
		}
		supported, regEpoch := registry.GetGlobalRegistry().GetModelsAndEpochForClient(id)
		projections := make([]registry.ClientModelProjection, 0, len(supported))
		for _, sm := range supported {
			if sm == nil || strings.TrimSpace(sm.ID) == "" {
				continue
			}
			projections = append(projections, m.clientModelProjectionForAuth(snapshot, sm.ID, now))
		}
		if len(projections) > 0 {
			registry.GetGlobalRegistry().ApplyClientModelProjections(id, regEpoch, snapshot.Generation, projections)
		}
	}
	if cooled {
		// persistCooldownStates reads the store under m.mu (a config reload
		// may swap it) and does nothing when there is none.
		m.persistCooldownStates(context.Background())
	}
	return len(targets)
}

// applyDevinUserFreeLimitCooldown cools the given models of one login until
// deadline, never shortening a longer cooldown already in place. It returns a
// snapshot and the models it changed.
func (m *Manager) applyDevinUserFreeLimitCooldown(ctx context.Context, authID string, models []string, deadline time.Time, lastErr *Error, now time.Time) (*Auth, []string) {
	release := m.lockAuthMutation(authID)
	defer release()
	m.mu.Lock()
	defer m.mu.Unlock()
	auth, ok := m.auths[authID]
	if !ok || auth == nil || auth.Disabled || auth.Status == StatusDisabled || m.cooldownDisabledForAuth(auth) {
		return nil, nil
	}
	// A live credential-quota wrap already blocks every model and composes its
	// own layers; writing the outer model fields here would break that.
	if auth.Quota.Reason == "credential_quota" && auth.Quota.NextRecoverAt.After(now) {
		return nil, nil
	}
	seq := m.currentExecutionSeq()
	var changed []string
	for _, model := range models {
		state := ensureModelState(auth, model)
		if !state.NextRetryAfter.Before(deadline) {
			continue
		}
		state.Unavailable = true
		state.Status = StatusError
		state.UpdatedAt = now
		state.NextRetryAfter = deadline
		state.LastError = cloneError(lastErr)
		if lastErr != nil {
			state.StatusMessage = lastErr.Message
		}
		applyCooldownFields(&state.Quota, QuotaState{
			Exceeded:      true,
			Reason:        "quota",
			NextRecoverAt: deadline,
			BackoffLevel:  state.Quota.BackoffLevel,
		})
		state.cooldownRecordedSeq = seq
		changed = append(changed, model)
	}
	if len(changed) == 0 {
		return nil, nil
	}
	updateAggregatedAvailability(auth, now)
	auth.Generation++
	auth.UpdatedAt = now
	_ = m.persistLocked(ctx, auth)
	return auth.Clone(), changed
}
