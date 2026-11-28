package grouptransfer

import (
	"container/list"
	"errors"
	"io"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"

	"github.com/schollz/croc/v11/src/croc"
)

// Source serves file reads for every session in a group. A peer-assisted
// extension could implement it over chunks fetched from other receivers.
type Source interface {
	ReadAt(path string, p []byte, off int64) (int, error)
}

// SourceStats counts reads served by a SharedSource.
type SourceStats struct {
	Reads       int64 // ReadAt calls served
	CacheHits   int64 // reads answered from the chunk cache
	Coalesced   int64 // reads that waited for an identical in-flight read
	DiskReads   int64 // reads that reached the file
	DiskBytes   int64 // bytes read from files
	OpenHandles int   // files currently open
}

// SharedSource owns one read handle per file for the whole group. Sessions
// never close it: each session takes a reference with Acquire and drops it
// with Release, and the file is closed when the last reference goes.
//
// With cacheBytes > 0 it also keeps recently read chunks, so receivers that
// are close together in the file share one disk read. Identical reads that
// overlap in time are coalesced even without a cache. Only plaintext is
// shared; every session still encrypts with its own key.
type SharedSource struct {
	mu       sync.Mutex
	files    map[string]*sharedFile
	inflight map[chunkKey]*inflightRead

	cacheCap   int64
	cacheBytes int64
	lru        *list.List
	cache      map[chunkKey]*list.Element

	reads, hits, coalesced, diskReads, diskBytes atomic.Int64
}

type sharedFile struct {
	f    *os.File
	refs int
}

type chunkKey struct {
	path string
	off  int64
	size int
}

type cachedChunk struct {
	key  chunkKey
	data []byte
	eof  bool
}

type inflightRead struct {
	done chan struct{}
	data []byte
	err  error
}

// NewSharedSource creates a source; cacheBytes 0 disables the chunk cache.
func NewSharedSource(cacheBytes int64) *SharedSource {
	return &SharedSource{
		files:    map[string]*sharedFile{},
		inflight: map[chunkKey]*inflightRead{},
		cacheCap: cacheBytes,
		lru:      list.New(),
		cache:    map[chunkKey]*list.Element{},
	}
}

func normalizePath(p string) string {
	abs, err := filepath.Abs(filepath.FromSlash(p))
	if err != nil {
		return filepath.Clean(p)
	}
	return abs
}

// Acquire takes a reference to path, opening it on first use.
func (s *SharedSource) Acquire(path string) error {
	key := normalizePath(path)
	s.mu.Lock()
	defer s.mu.Unlock()
	if sf, ok := s.files[key]; ok {
		sf.refs++
		return nil
	}
	f, err := os.Open(key)
	if err != nil {
		return err
	}
	s.files[key] = &sharedFile{f: f, refs: 1}
	return nil
}

// Release drops a reference and closes the file after the last one.
func (s *SharedSource) Release(path string) error {
	key := normalizePath(path)
	s.mu.Lock()
	defer s.mu.Unlock()
	sf, ok := s.files[key]
	if !ok {
		return croc.ErrNotShared
	}
	sf.refs--
	if sf.refs > 0 {
		return nil
	}
	delete(s.files, key)
	s.dropCachedLocked(key)
	return sf.f.Close()
}

// Refs returns the reference count of path (0 when not open).
func (s *SharedSource) Refs(path string) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	if sf, ok := s.files[normalizePath(path)]; ok {
		return sf.refs
	}
	return 0
}

// Close closes every file regardless of references.
func (s *SharedSource) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	var errs []error
	for k, sf := range s.files {
		errs = append(errs, sf.f.Close())
		delete(s.files, k)
	}
	s.lru.Init()
	s.cache = map[chunkKey]*list.Element{}
	s.cacheBytes = 0
	return errors.Join(errs...)
}

// Stats returns counters.
func (s *SharedSource) Stats() SourceStats {
	s.mu.Lock()
	open := len(s.files)
	s.mu.Unlock()
	return SourceStats{
		Reads: s.reads.Load(), CacheHits: s.hits.Load(), Coalesced: s.coalesced.Load(),
		DiskReads: s.diskReads.Load(), DiskBytes: s.diskBytes.Load(), OpenHandles: open,
	}
}

// ReadAt implements Source and croc.GroupHooks.ReadAt. It returns
// croc.ErrNotShared for paths no session has acquired.
func (s *SharedSource) ReadAt(path string, p []byte, off int64) (int, error) {
	key := chunkKey{path: normalizePath(path), off: off, size: len(p)}
	s.mu.Lock()
	sf, ok := s.files[key.path]
	if !ok {
		s.mu.Unlock()
		return 0, croc.ErrNotShared
	}
	s.reads.Add(1)
	if el, ok := s.cache[key]; ok {
		s.lru.MoveToFront(el)
		c := el.Value.(*cachedChunk)
		n := copy(p, c.data)
		s.mu.Unlock()
		s.hits.Add(1)
		if c.eof {
			return n, io.EOF
		}
		return n, nil
	}
	if in, ok := s.inflight[key]; ok {
		s.mu.Unlock()
		<-in.done
		s.coalesced.Add(1)
		n := copy(p, in.data)
		return n, in.err
	}
	in := &inflightRead{done: make(chan struct{})}
	s.inflight[key] = in
	f := sf.f
	s.mu.Unlock()

	n, err := f.ReadAt(p, off)
	s.diskReads.Add(1)
	s.diskBytes.Add(int64(n))
	in.data = append([]byte(nil), p[:n]...)
	in.err = err

	s.mu.Lock()
	delete(s.inflight, key)
	if s.cacheCap > 0 && (err == nil || err == io.EOF) && n > 0 {
		s.storeLocked(&cachedChunk{key: key, data: in.data, eof: err == io.EOF})
	}
	s.mu.Unlock()
	close(in.done)
	return n, err
}

func (s *SharedSource) storeLocked(c *cachedChunk) {
	if int64(len(c.data)) > s.cacheCap {
		return
	}
	s.cache[c.key] = s.lru.PushFront(c)
	s.cacheBytes += int64(len(c.data))
	for s.cacheBytes > s.cacheCap {
		back := s.lru.Back()
		old := back.Value.(*cachedChunk)
		s.lru.Remove(back)
		delete(s.cache, old.key)
		s.cacheBytes -= int64(len(old.data))
	}
}

func (s *SharedSource) dropCachedLocked(path string) {
	for el := s.lru.Front(); el != nil; {
		next := el.Next()
		c := el.Value.(*cachedChunk)
		if c.key.path == path {
			s.lru.Remove(el)
			delete(s.cache, c.key)
			s.cacheBytes -= int64(len(c.data))
		}
		el = next
	}
}
