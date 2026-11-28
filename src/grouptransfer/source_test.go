package grouptransfer

import (
	"bytes"
	"errors"
	"io"
	"os"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/schollz/croc/v11/src/croc"
)

func TestSharedSourceRefCountAndCache(t *testing.T) {
	path := writeRandomFile(t, t.TempDir(), "f.bin", 3*ChunkSize+100)
	want, _ := os.ReadFile(path)
	s := NewSharedSource(1 << 20)

	if _, err := s.ReadAt(path, make([]byte, 10), 0); !errors.Is(err, croc.ErrNotShared) {
		t.Fatalf("unregistered path: %v", err)
	}
	for range 3 { // three receivers
		if err := s.Acquire(path); err != nil {
			t.Fatal(err)
		}
	}
	if s.Refs(path) != 3 {
		t.Fatalf("refs = %d", s.Refs(path))
	}
	for r := range 3 {
		var got []byte
		for off := int64(0); ; off += ChunkSize {
			buf := make([]byte, ChunkSize)
			n, err := s.ReadAt(path, buf, off)
			got = append(got, buf[:n]...)
			if err == io.EOF {
				break
			}
			if err != nil {
				t.Fatal(err)
			}
		}
		if !bytes.Equal(got, want) {
			t.Fatalf("receiver %d read wrong bytes", r)
		}
	}
	st := s.Stats()
	if st.DiskReads != 4 || st.CacheHits != 8 {
		t.Fatalf("disk reads %d, hits %d; want 4 and 8", st.DiskReads, st.CacheHits)
	}
	_ = s.Release(path)
	_ = s.Release(path)
	if s.Stats().OpenHandles != 1 {
		t.Fatal("file closed while a receiver still holds it")
	}
	_ = s.Release(path)
	if s.Stats().OpenHandles != 0 {
		t.Fatal("file left open after the last release")
	}
	if _, err := s.ReadAt(path, make([]byte, 1), 0); !errors.Is(err, croc.ErrNotShared) {
		t.Fatalf("released path still served: %v", err)
	}
}

func TestSharedSourceCacheEviction(t *testing.T) {
	path := writeRandomFile(t, t.TempDir(), "f.bin", 4*ChunkSize)
	s := NewSharedSource(2 * ChunkSize)
	_ = s.Acquire(path)
	buf := make([]byte, ChunkSize)
	for off := int64(0); off < 4*ChunkSize; off += ChunkSize {
		_, _ = s.ReadAt(path, buf, off)
	}
	_, _ = s.ReadAt(path, buf, 0) // evicted
	_, _ = s.ReadAt(path, buf, 3*ChunkSize)
	st := s.Stats()
	if st.DiskReads != 5 || st.CacheHits != 1 {
		t.Fatalf("disk %d hits %d", st.DiskReads, st.CacheHits)
	}
}

func TestSharedSourceConcurrentReads(t *testing.T) {
	path := writeRandomFile(t, t.TempDir(), "f.bin", 64*ChunkSize)
	want, _ := os.ReadFile(path)
	s := NewSharedSource(0) // no cache: only coalescing
	_ = s.Acquire(path)
	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() {
			buf := make([]byte, ChunkSize)
			for off := int64(0); off < int64(len(want)); off += ChunkSize {
				n, err := s.ReadAt(path, buf, off)
				if err != nil && err != io.EOF {
					t.Error(err)
					return
				}
				if !bytes.Equal(buf[:n], want[off:off+int64(n)]) {
					t.Error("wrong bytes")
					return
				}
			}
		})
	}
	wg.Wait()
	_ = s.Close()
}

func TestPrepareCacheHashesOnce(t *testing.T) {
	c := NewPrepareCache()
	key := croc.PrepareKey{Path: "/x", Algorithm: "xxhash", Size: 10}
	var calls atomic.Int32
	compute := func() ([]byte, bool, error) {
		calls.Add(1)
		return []byte{1, 2, 3}, true, nil
	}
	var wg sync.WaitGroup
	for range 10 {
		wg.Go(func() {
			h, comp, err := c.Prepare(key, compute)
			if err != nil || !bytes.Equal(h, []byte{1, 2, 3}) || !comp {
				t.Error("bad result")
			}
		})
	}
	wg.Wait()
	if calls.Load() != 1 {
		t.Fatalf("computed %d times", calls.Load())
	}
	// A changed file is a different key.
	key.Size = 11
	_, _, _ = c.Prepare(key, compute)
	if calls.Load() != 2 {
		t.Fatal("stale hash reused for a changed file")
	}
	// Errors are not cached.
	bad := croc.PrepareKey{Path: "/bad"}
	fail := true
	_, _, err := c.Prepare(bad, func() ([]byte, bool, error) {
		if fail {
			return nil, false, errors.New("cancelled")
		}
		return []byte{9}, false, nil
	})
	if err == nil {
		t.Fatal("want error")
	}
	fail = false
	h, _, err := c.Prepare(bad, func() ([]byte, bool, error) { return []byte{9}, false, nil })
	if err != nil || h[0] != 9 {
		t.Fatal("failed preparation was cached")
	}
}

func TestPeerStateMachine(t *testing.T) {
	p := newPeerSession("A", "code", 0, 100)
	if p.weight != 1 {
		t.Fatal("weight floor")
	}
	if p.setState(Completed, nil) {
		t.Fatal("Waiting -> Completed must be rejected")
	}
	for _, s := range []PeerState{Authenticated, Ready, Transferring, Disconnected, Authenticated, Transferring, Completed} {
		if !p.setState(s, nil) {
			t.Fatalf("transition to %v rejected", s)
		}
	}
	if p.setState(Failed, nil) {
		t.Fatal("terminal state changed")
	}
	p.addSent(150)
	if pct := p.Snapshot().Percent(); pct != 100 {
		t.Fatalf("percent %v", pct)
	}
}
