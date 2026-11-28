package grouptransfer

import (
	"sync"
	"sync/atomic"

	"github.com/schollz/croc/v11/src/croc"
)

// PrepareCache memoises croc's per-file preparation (content hash and the
// compression decision). Upstream croc prepares every file inside every
// session, so N receivers cost N full reads of each file before the first
// byte is sent. With the cache the group hashes each file once.
//
// The key includes size, mode and modification time, so a file edited
// between sessions is hashed again. Failed computations are not cached:
// a waiter whose leader failed (for example because that receiver's
// session was cancelled mid-hash) computes again itself.
type PrepareCache struct {
	mu      sync.Mutex
	entries map[croc.PrepareKey]*prepEntry

	computes atomic.Int64
	hits     atomic.Int64
}

type prepEntry struct {
	done       chan struct{}
	hash       []byte
	compressed bool
	err        error
}

// NewPrepareCache returns an empty cache.
func NewPrepareCache() *PrepareCache {
	return &PrepareCache{entries: map[croc.PrepareKey]*prepEntry{}}
}

// Prepare implements croc.GroupHooks.PrepareFile.
func (c *PrepareCache) Prepare(key croc.PrepareKey, compute func() ([]byte, bool, error)) ([]byte, bool, error) {
	for {
		c.mu.Lock()
		if e, ok := c.entries[key]; ok {
			c.mu.Unlock()
			<-e.done
			if e.err == nil {
				c.hits.Add(1)
				return append([]byte(nil), e.hash...), e.compressed, nil
			}
			continue // leader failed and removed its entry; try again
		}
		e := &prepEntry{done: make(chan struct{})}
		c.entries[key] = e
		c.mu.Unlock()

		c.computes.Add(1)
		e.hash, e.compressed, e.err = compute()
		if e.err != nil {
			c.mu.Lock()
			delete(c.entries, key)
			c.mu.Unlock()
		}
		close(e.done)
		return append([]byte(nil), e.hash...), e.compressed, e.err
	}
}

// Stats returns how many preparations ran and how many were reused.
func (c *PrepareCache) Stats() (computes, hits int64) {
	return c.computes.Load(), c.hits.Load()
}
