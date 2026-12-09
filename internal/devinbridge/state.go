package devinbridge

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"time"

	"github.com/MoeForge/moego/json"
	log "github.com/sirupsen/logrus"
)

const (
	ticketQueued = "queued"
	ticketFailed = "failed"

	// maxRememberedSessions bounds the session-to-org map; a forgotten entry
	// only costs one lookup per org the next time the session is used.
	maxRememberedSessions = 5000
	// failedPromptChars is how much of a failed ticket's prompt is kept.
	failedPromptChars = 200
)

var errQueueFull = errors.New("queue is full")

// Ticket is a queued create that waits for a free slot.
type Ticket struct {
	ID int64 `json:"ticket"`
	// SessionID is chosen when the ticket is queued and reused by every
	// attempt, so a create whose response was lost is found, never repeated.
	SessionID  string    `json:"session_id"`
	Prompt     string    `json:"prompt"`
	Org        string    `json:"org,omitempty"`
	Request    []byte    `json:"request,omitempty"`
	EnqueuedAt time.Time `json:"enqueued_at"`
	Attempts   int       `json:"attempts"`
	LastError  string    `json:"last_error,omitempty"`
	Status     string    `json:"status"`
	FailedAt   time.Time `json:"failed_at,omitzero"`
}

// StoppedOrg records a refusal that halted starts for one org until resumed.
type StoppedOrg struct {
	Reason string    `json:"reason"`
	At     time.Time `json:"at"`
}

// PendingCreate records a session_id this bridge is about to create upstream,
// so recovery after a lost response or restart only trusts bridge-initiated IDs.
type PendingCreate struct {
	Org    string    `json:"org"`
	Origin string    `json:"origin,omitempty"`
	At     time.Time `json:"at"`
}

const (
	sessionOriginAPI  = "api"
	sessionOriginChat = "chat"
)

type persistedState struct {
	NextTicket         int64                    `json:"next_ticket"`
	Tickets            []*Ticket                `json:"tickets"`
	Sessions           map[string]string        `json:"sessions"`
	FreeSessions       map[string]bool          `json:"free_sessions,omitempty"`
	FreeSessionOrigins map[string]string        `json:"free_session_origins,omitempty"`
	PendingCreates     map[string]PendingCreate `json:"pending_creates,omitempty"`
	WebappToken        string                   `json:"webapp_token,omitempty"`
	WebappTokenSetAt   time.Time                `json:"webapp_token_set_at,omitzero"`
	UserAgent          string                   `json:"user_agent,omitempty"`
	UserAgentSource    string                   `json:"user_agent_source,omitempty"`
	UserAgentSetAt     time.Time                `json:"user_agent_set_at,omitzero"`
	// CreateTimes are the creates sent in the last hour (max-creates-per-hour).
	CreateTimes []time.Time `json:"create_times,omitempty"`
	// Halted is the global kill switch: no new sessions start while true.
	Halted       bool                  `json:"halted,omitempty"`
	HaltedReason string                `json:"halted_reason,omitempty"`
	HaltedAt     time.Time             `json:"halted_at,omitzero"`
	StoppedOrgs  map[string]StoppedOrg `json:"stopped_orgs,omitempty"`
}

// stateStore keeps the queue, the session-to-org map and the refreshed webapp
// token in one JSON file, rewritten atomically on every change.
type stateStore struct {
	mu    sync.Mutex
	path  string
	state persistedState
}

func openStateStore(path string) (*stateStore, error) {
	s := &stateStore{path: path, state: persistedState{
		NextTicket:         1,
		Sessions:           map[string]string{},
		FreeSessions:       map[string]bool{},
		FreeSessionOrigins: map[string]string{},
		PendingCreates:     map[string]PendingCreate{},
	}}
	if path == "" {
		return s, nil
	}
	data, errRead := os.ReadFile(path)
	if errors.Is(errRead, os.ErrNotExist) {
		return s, nil
	}
	if errRead != nil {
		return nil, fmt.Errorf("devin bridge: read state file: %w", errRead)
	}
	if errDecode := json.Unmarshal(data, &s.state); errDecode != nil {
		return nil, fmt.Errorf("devin bridge: decode state file %s: %w", path, errDecode)
	}
	if s.state.Sessions == nil {
		s.state.Sessions = map[string]string{}
	}
	if s.state.FreeSessions == nil {
		s.state.FreeSessions = map[string]bool{}
	}
	if s.state.FreeSessionOrigins == nil {
		s.state.FreeSessionOrigins = map[string]string{}
	}
	if s.state.PendingCreates == nil {
		s.state.PendingCreates = map[string]PendingCreate{}
	}
	if s.state.NextTicket < 1 {
		s.state.NextTicket = 1
	}
	for _, t := range s.state.Tickets {
		if t.ID >= s.state.NextTicket {
			s.state.NextTicket = t.ID + 1
		}
		if t.SessionID == "" || !validSessionID(t.SessionID) {
			t.SessionID = newSessionID()
		}
	}
	return s, nil
}

// saveLocked writes the state; the caller holds s.mu. A failed write is logged
// and the in-memory state stays authoritative until the next successful save.
func (s *stateStore) saveLocked() {
	if s.path == "" {
		return
	}
	data, errEncode := json.MarshalIndent(s.state, "", "  ")
	if errEncode != nil {
		log.WithError(errEncode).Error("devin bridge: encode state")
		return
	}
	if errDir := os.MkdirAll(filepath.Dir(s.path), 0o700); errDir != nil {
		log.WithError(errDir).Error("devin bridge: create state dir")
		return
	}
	// A fresh 0600 temp file (never an existing path or symlink) renamed over
	// the state file, so a crash or a planted link cannot leak or corrupt it.
	tmp, errTemp := os.CreateTemp(filepath.Dir(s.path), filepath.Base(s.path)+".*.tmp")
	if errTemp != nil {
		log.WithError(errTemp).Error("devin bridge: create temp state file")
		return
	}
	_, errWrite := tmp.Write(data)
	errSync := tmp.Sync()
	errClose := tmp.Close()
	if errWrite != nil || errSync != nil || errClose != nil {
		log.Errorf("devin bridge: write state: %v %v %v", errWrite, errSync, errClose)
		_ = os.Remove(tmp.Name())
		return
	}
	if errRename := os.Rename(tmp.Name(), s.path); errRename != nil {
		log.WithError(errRename).Error("devin bridge: replace state file")
		_ = os.Remove(tmp.Name())
	}
}

func (s *stateStore) sessionOrg(id string) (string, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	org, ok := s.state.Sessions[id]
	return org, ok
}

func (s *stateStore) freeSessionOrg(id string) (string, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.state.FreeSessions[id] {
		return "", false
	}
	org, ok := s.state.Sessions[id]
	return org, ok
}

func (s *stateStore) chatFreeSessionOrg(id string) (string, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.state.FreeSessions[id] {
		return "", false
	}
	if s.state.FreeSessionOrigins[id] != sessionOriginChat {
		return "", false
	}
	org, ok := s.state.Sessions[id]
	return org, ok
}

func (s *stateStore) rememberSession(id, org string) {
	s.rememberSessionWithMode(id, org, false, "")
}

func (s *stateStore) rememberFreeSession(id, org string) {
	s.rememberSessionWithMode(id, org, true, sessionOriginAPI)
}

func (s *stateStore) rememberFreeSessionWithOrigin(id, org, origin string) {
	if origin == "" {
		origin = sessionOriginAPI
	}
	s.rememberSessionWithMode(id, org, true, origin)
}

func (s *stateStore) rememberSessionWithMode(id, org string, free bool, origin string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	changed := s.state.Sessions[id] != org
	if free && (!s.state.FreeSessions[id] || (origin != "" && s.state.FreeSessionOrigins[id] != origin)) {
		changed = true
	}
	if !changed {
		return
	}
	s.state.Sessions[id] = org
	if free {
		if s.state.FreeSessions == nil {
			s.state.FreeSessions = map[string]bool{}
		}
		s.state.FreeSessions[id] = true
		if origin != "" {
			if s.state.FreeSessionOrigins == nil {
				s.state.FreeSessionOrigins = map[string]string{}
			}
			s.state.FreeSessionOrigins[id] = origin
		}
	}
	if len(s.state.Sessions) > maxRememberedSessions {
		for k := range s.state.Sessions {
			if len(s.state.Sessions) <= maxRememberedSessions*4/5 {
				break
			}
			if k != id {
				delete(s.state.Sessions, k)
				delete(s.state.FreeSessions, k)
				delete(s.state.FreeSessionOrigins, k)
			}
		}
	}
	s.saveLocked()
}

func (s *stateStore) recordPendingCreate(id, org, origin string, at time.Time) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.state.PendingCreates == nil {
		s.state.PendingCreates = map[string]PendingCreate{}
	}
	cutoff := at.Add(-24 * time.Hour)
	for k, rec := range s.state.PendingCreates {
		if !rec.At.IsZero() && rec.At.Before(cutoff) {
			delete(s.state.PendingCreates, k)
		}
	}
	s.state.PendingCreates[id] = PendingCreate{Org: org, Origin: origin, At: at}
	s.saveLocked()
}

func (s *stateStore) pendingCreate(id string) (PendingCreate, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	rec, ok := s.state.PendingCreates[id]
	return rec, ok
}

func (s *stateStore) clearPendingCreate(id string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, ok := s.state.PendingCreates[id]; !ok {
		return
	}
	delete(s.state.PendingCreates, id)
	s.saveLocked()
}

// recentCreates returns the creates sent after cutoff.
func (s *stateStore) recentCreates(cutoff time.Time) []time.Time {
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []time.Time
	for _, at := range s.state.CreateTimes {
		if at.After(cutoff) {
			out = append(out, at)
		}
	}
	return out
}

// recordCreate stores a create and drops those at or before cutoff.
func (s *stateStore) recordCreate(at, cutoff time.Time) {
	s.mu.Lock()
	defer s.mu.Unlock()
	kept := s.state.CreateTimes[:0]
	for _, t := range s.state.CreateTimes {
		if t.After(cutoff) {
			kept = append(kept, t)
		}
	}
	s.state.CreateTimes = append(kept, at)
	s.saveLocked()
}

func (s *stateStore) webappToken() (string, time.Time) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.state.WebappToken, s.state.WebappTokenSetAt
}

func (s *stateStore) setWebappToken(token string, at time.Time) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.state.WebappToken = token
	s.state.WebappTokenSetAt = at
	s.saveLocked()
}

func (s *stateStore) userAgent() (string, string, time.Time) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.state.UserAgent, s.state.UserAgentSource, s.state.UserAgentSetAt
}

func (s *stateStore) setUserAgent(ua, source string, at time.Time) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.state.UserAgent, s.state.UserAgentSource, s.state.UserAgentSetAt = ua, source, at
	s.saveLocked()
}

// pruneFailed drops failed tickets that failed before cutoff (tickets saved
// without a failure time count from when they were queued).
func (s *stateStore) pruneFailed(cutoff time.Time) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	kept := s.state.Tickets[:0]
	dropped := 0
	for _, t := range s.state.Tickets {
		failedAt := t.FailedAt
		if failedAt.IsZero() {
			failedAt = t.EnqueuedAt
		}
		if t.Status == ticketFailed && failedAt.Before(cutoff) {
			dropped++
			continue
		}
		kept = append(kept, t)
	}
	if dropped > 0 {
		s.state.Tickets = kept
		s.saveLocked()
	}
	return dropped
}

// enqueue adds a ticket unless maxQueued tickets are already waiting.
func (s *stateStore) enqueue(prompt, org, sessionID string, request []byte, at time.Time, maxQueued int) (Ticket, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.queuedCountLocked() >= maxQueued {
		return Ticket{}, errQueueFull
	}
	t := &Ticket{
		ID:         s.state.NextTicket,
		SessionID:  sessionID,
		Prompt:     prompt,
		Org:        org,
		Request:    request,
		EnqueuedAt: at,
		Status:     ticketQueued,
	}
	s.state.NextTicket++
	s.state.Tickets = append(s.state.Tickets, t)
	s.saveLocked()
	return *t, nil
}

func (s *stateStore) queuedCountLocked() int {
	n := 0
	for _, t := range s.state.Tickets {
		if t.Status == ticketQueued {
			n++
		}
	}
	return n
}

// queued returns copies of the queued tickets, oldest first.
func (s *stateStore) queued() []Ticket {
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []Ticket
	for _, t := range s.state.Tickets {
		if t.Status == ticketQueued {
			out = append(out, *t)
		}
	}
	return out
}

// startAttempt marks a queued ticket in flight and counts the attempt. It
// returns false when the ticket was cancelled or is no longer queued.
func (s *stateStore) startAttempt(id int64) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, t := range s.state.Tickets {
		if t.ID == id && t.Status == ticketQueued {
			t.Attempts++
			s.saveLocked()
			return true
		}
	}
	return false
}

// fail marks a ticket failed, drops its request body and long prompt, and
// keeps at most maxFailed failed tickets (the oldest go first).
func (s *stateStore) fail(id int64, reason string, at time.Time, maxFailed int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	failed := 0
	for _, t := range s.state.Tickets {
		if t.ID == id {
			t.Status, t.LastError, t.FailedAt, t.Request = ticketFailed, reason, at, nil
			if r := []rune(t.Prompt); len(r) > failedPromptChars {
				t.Prompt = string(r[:failedPromptChars])
			}
		}
		if t.Status == ticketFailed {
			failed++
		}
	}
	if failed > maxFailed {
		kept := s.state.Tickets[:0]
		for _, t := range s.state.Tickets {
			if t.Status == ticketFailed && failed > maxFailed {
				failed--
				continue
			}
			kept = append(kept, t)
		}
		s.state.Tickets = kept
	}
	s.saveLocked()
}

func (s *stateStore) update(id int64, fn func(*Ticket)) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, t := range s.state.Tickets {
		if t.ID == id {
			fn(t)
			s.saveLocked()
			return
		}
	}
}

func (s *stateStore) remove(id int64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for i, t := range s.state.Tickets {
		if t.ID == id {
			s.state.Tickets = append(s.state.Tickets[:i], s.state.Tickets[i+1:]...)
			s.saveLocked()
			return
		}
	}
}

// tickets returns copies of all tickets in queue order.
func (s *stateStore) tickets() []Ticket {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]Ticket, 0, len(s.state.Tickets))
	for _, t := range s.state.Tickets {
		out = append(out, *t)
	}
	return out
}

func (s *stateStore) halted() (bool, string, time.Time) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.state.Halted, s.state.HaltedReason, s.state.HaltedAt
}

func (s *stateStore) setHalted(halted bool, reason string, at time.Time) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.state.Halted = halted
	if halted {
		s.state.HaltedReason = reason
		s.state.HaltedAt = at
	} else {
		s.state.HaltedReason = ""
		s.state.HaltedAt = time.Time{}
	}
	s.saveLocked()
}

func (s *stateStore) stoppedOrg(name string) (StoppedOrg, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.state.StoppedOrgs == nil {
		return StoppedOrg{}, false
	}
	rec, ok := s.state.StoppedOrgs[name]
	return rec, ok
}

func (s *stateStore) stopOrg(name, reason string, at time.Time) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.state.StoppedOrgs == nil {
		s.state.StoppedOrgs = map[string]StoppedOrg{}
	}
	s.state.StoppedOrgs[name] = StoppedOrg{Reason: reason, At: at}
	s.saveLocked()
}

func (s *stateStore) resumeOrg(name string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.state.StoppedOrgs == nil {
		return false
	}
	if _, ok := s.state.StoppedOrgs[name]; !ok {
		return false
	}
	delete(s.state.StoppedOrgs, name)
	s.saveLocked()
	return true
}

func (s *stateStore) stoppedOrgs() map[string]StoppedOrg {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make(map[string]StoppedOrg, len(s.state.StoppedOrgs))
	for k, v := range s.state.StoppedOrgs {
		out[k] = v
	}
	return out
}
