package auth

import (
	"context"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	log "github.com/sirupsen/logrus"
)

// Two hubs serve the same Devin user, so a free-model refusal seen by one must
// hold the user on the other too; otherwise each hub is refused once per
// window before it learns. Active refusals ride on the coordinator exchanges
// both hubs already make: the peer sends its freezes with every acquire and
// renew, and the coordinator answers with its own.

// DevinFreeze is one Devin user's free-model refusal: the user's SWE models
// are refused until Until.
type DevinFreeze struct {
	User    string    `json:"user"`
	Until   time.Time `json:"until"`
	Message string    `json:"message,omitempty"`
}

type devinFreezeBook struct {
	mu    sync.Mutex
	users map[string]DevinFreeze
}

// note records f and reports whether it extends what was known for its user.
func (b *devinFreezeBook) note(f DevinFreeze, now time.Time) bool {
	f.User = strings.TrimSpace(f.User)
	b.mu.Lock()
	defer b.mu.Unlock()
	b.pruneLocked(now)
	if f.User == "" || !f.Until.After(now) {
		return false
	}
	if known, ok := b.users[f.User]; ok && !f.Until.After(known.Until) {
		return false
	}
	if b.users == nil {
		b.users = make(map[string]DevinFreeze)
	}
	b.users[f.User] = f
	return true
}

func (b *devinFreezeBook) active(now time.Time) []DevinFreeze {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.pruneLocked(now)
	if len(b.users) == 0 {
		return nil
	}
	out := make([]DevinFreeze, 0, len(b.users))
	for _, f := range b.users {
		out = append(out, f)
	}
	return out
}

func (b *devinFreezeBook) pruneLocked(now time.Time) {
	for user, f := range b.users {
		if !f.Until.After(now) {
			delete(b.users, user)
		}
	}
}

var devinPeerFreezeHook atomic.Pointer[func(DevinFreeze)]

// SetDevinPeerFreezeHook registers fn, called when another hub reports a
// free-model refusal for a Devin user this hub has a login of. The Devin
// executor uses it to hold calls that were already past credential selection.
func SetDevinPeerFreezeHook(fn func(DevinFreeze)) {
	if fn == nil {
		devinPeerFreezeHook.Store(nil)
		return
	}
	devinPeerFreezeHook.Store(&fn)
}

// devinFreezeExchange is what the coordinator link needs from the manager.
type devinFreezeExchange interface {
	devinFreezesForPeer() []DevinFreeze
	mergePeerDevinFreezes(freezes []DevinFreeze)
}

func (m *Manager) devinFreezesForPeer() []DevinFreeze {
	if m == nil {
		return nil
	}
	return m.devinFreezes.active(time.Now())
}

// noteDevinFreeze records a refusal this hub saw and pushes it to the
// coordinator at once when this hub is a peer.
func (m *Manager) noteDevinFreeze(f DevinFreeze, now time.Time) {
	if !m.devinFreezes.note(f, now) || m.concurrency == nil {
		return
	}
	if _, remote := m.concurrency.settings(); remote != nil {
		remote.kickSync()
	}
}

// mergePeerDevinFreezes applies refusals another hub saw: every login of the
// user is cooled until the same reset, as a local refusal would.
func (m *Manager) mergePeerDevinFreezes(freezes []DevinFreeze) {
	if m == nil {
		return
	}
	now := time.Now()
	for _, f := range freezes {
		f.User = strings.TrimSpace(f.User)
		if !m.devinFreezes.note(f, now) {
			continue
		}
		lastErr := &Error{HTTPStatus: http.StatusTooManyRequests, Message: f.Message}
		if m.coolDevinUser(context.Background(), f.User, "", f.Until, lastErr, now) == 0 {
			continue
		}
		log.Infof("devin free limit reported by the peer hub: holding user %s until %s", f.User, f.Until.UTC().Format(time.RFC3339))
		if hook := devinPeerFreezeHook.Load(); hook != nil {
			(*hook)(f)
		}
	}
}
