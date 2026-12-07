package auth

import (
	"context"
	"strings"
	"sync"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v8/internal/kvstore"
	log "github.com/sirupsen/logrus"
)

const (
	sessionAffinityPersistPrefix = "session-affinity:auth:v1:"
	// Bounds the write-throttle memo; clearing it only costs one extra write per live session.
	sessionAffinityPersistMemoLimit = 4096
)

type persistedAffinityWrite struct {
	authID string
	at     time.Time
}

// sessionAffinityPersistence writes explicit session bindings through to the KV
// store (local bbolt or Home) so a restart keeps each session on the credential
// that holds its prompt cache. The in-memory SessionCache stays authoritative;
// the store is read only when memory has no binding for the key.
type sessionAffinityPersistence struct {
	ttl    time.Duration
	now    func() time.Time
	client func() (kvstore.KVClient, bool, error)

	mu      sync.Mutex
	written map[string]persistedAffinityWrite
}

func newSessionAffinityPersistence(ttl time.Duration) *sessionAffinityPersistence {
	return &sessionAffinityPersistence{
		ttl:     ttl,
		now:     time.Now,
		client:  kvstore.CurrentKVClient,
		written: make(map[string]persistedAffinityWrite),
	}
}

func sessionAffinityPersistKey(cacheKey string) string {
	return sessionAffinityPersistPrefix + kvstore.HashKeyPart(cacheKey)
}

func (p *sessionAffinityPersistence) kv() kvstore.KVClient {
	if p == nil || p.client == nil {
		return nil
	}
	client, kvMode, errClient := p.client()
	if !kvMode || errClient != nil || client == nil {
		return nil
	}
	return client
}

// Remember records a binding that just served a successful request. Rewrites of
// an unchanged binding are throttled to one per quarter TTL, which keeps the
// stored expiry sliding with the in-memory one without a write per request. The
// stored copy lives a quarter TTL longer than memory, so a turn skipped by the
// throttle cannot leave it expiring before the in-memory binding.
func (p *sessionAffinityPersistence) Remember(cacheKey, authID string) {
	if p == nil || cacheKey == "" || authID == "" {
		return
	}
	now := p.now()
	p.mu.Lock()
	last, ok := p.written[cacheKey]
	if ok && last.authID == authID && now.Sub(last.at) < p.ttl/4 {
		p.mu.Unlock()
		return
	}
	if len(p.written) >= sessionAffinityPersistMemoLimit {
		clear(p.written)
	}
	p.written[cacheKey] = persistedAffinityWrite{authID: authID, at: now}
	p.mu.Unlock()

	client := p.kv()
	if client == nil {
		return
	}
	if _, errSet := client.KVSet(context.Background(), sessionAffinityPersistKey(cacheKey), []byte(authID), kvstore.KVSetOptions{EX: p.ttl + p.ttl/4}); errSet != nil {
		p.mu.Lock()
		delete(p.written, cacheKey)
		p.mu.Unlock()
		log.Debugf("session-affinity: persist binding failed: %v", errSet)
	}
}

// Forget removes a stored binding after a credential-attributed failure dropped
// it from memory, so a restart does not bring back a credential that just failed.
func (p *sessionAffinityPersistence) Forget(cacheKey string) {
	if p == nil || cacheKey == "" {
		return
	}
	p.mu.Lock()
	delete(p.written, cacheKey)
	p.mu.Unlock()
	client := p.kv()
	if client == nil {
		return
	}
	if _, errDel := client.KVDel(context.Background(), sessionAffinityPersistKey(cacheKey)); errDel != nil {
		log.Debugf("session-affinity: forget persisted binding failed: %v", errDel)
	}
}

// Lookup returns the stored credential for a key that memory does not hold.
func (p *sessionAffinityPersistence) Lookup(ctx context.Context, cacheKey string) (string, bool) {
	if p == nil || cacheKey == "" {
		return "", false
	}
	client := p.kv()
	if client == nil {
		return "", false
	}
	if ctx == nil {
		ctx = context.Background()
	}
	raw, found, errGet := client.KVGet(ctx, sessionAffinityPersistKey(cacheKey))
	if errGet != nil || !found {
		return "", false
	}
	authID := strings.TrimSpace(string(raw))
	return authID, authID != ""
}
