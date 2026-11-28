package peerassist

import (
	"errors"
	"fmt"
	"os"
	"path"
	"path/filepath"
	"sync"
)

// Store holds the chunks a node has.
type Store interface {
	Has(i int) bool
	Count() int
	Bitfield() []byte
	Read(i int) ([]byte, error)
	// Write stores a chunk that the caller has already verified.
	Write(i int, data []byte) error
	Close() error
}

type bitset []byte

func newBitset(n int) bitset    { return make(bitset, (n+7)/8) }
func (b bitset) get(i int) bool { return i >= 0 && i/8 < len(b) && b[i/8]&(1<<(uint(i)%8)) != 0 }
func (b bitset) set(i int)      { b[i/8] |= 1 << (uint(i) % 8) }
func (b bitset) clone() bitset  { return append(bitset(nil), b...) }
func bitsetFrom(raw []byte, n int) bitset {
	b := newBitset(n)
	copy(b, raw)
	// clear bits past n
	for i := n; i < len(b)*8; i++ {
		b[i/8] &^= 1 << (uint(i) % 8)
	}
	return b
}

// readChunk reads chunk i of the stream through readAt.
func readChunk(m *Manifest, i int, readAt func(fileIdx int, p []byte, off int64) error) ([]byte, error) {
	if i < 0 || i >= m.Chunks() {
		return nil, fmt.Errorf("chunk %d out of range", i)
	}
	buf := make([]byte, m.ChunkLen(i))
	if err := walkChunk(m, i, func(fi int, part []byte, off int64) error {
		return readAt(fi, part, off)
	}, buf); err != nil {
		return nil, err
	}
	return buf, nil
}

// walkChunk calls fn for every file segment of chunk i, with the matching
// slice of buf and the offset inside that file.
func walkChunk(m *Manifest, i int, fn func(fileIdx int, part []byte, off int64) error, buf []byte) error {
	off := int64(i) * int64(m.ChunkSize)
	for len(buf) > 0 {
		fi := fileAt(len(m.Files), func(k int) ManifestFile { return m.Files[k] }, off)
		if fi < 0 {
			return errors.New("chunk outside the payload")
		}
		f := m.Files[fi]
		within := off - f.Offset
		n := int(min(int64(len(buf)), f.Size-within))
		if err := fn(fi, buf[:n], within); err != nil {
			return err
		}
		buf = buf[n:]
		off += int64(n)
	}
	return nil
}

// ---------------------------------------------------------------- seed

// seedStore serves the sender's original files; it has every chunk.
type seedStore struct {
	m   *Manifest
	r   *streamReader
	all bitset
}

func newSeedStore(m *Manifest, src []sourceFile) *seedStore {
	all := newBitset(m.Chunks())
	for i := range m.Chunks() {
		all.set(i)
	}
	return &seedStore{m: m, r: newStreamReader(src), all: all}
}

func (s *seedStore) Has(i int) bool          { return i >= 0 && i < s.m.Chunks() }
func (s *seedStore) Count() int              { return s.m.Chunks() }
func (s *seedStore) Bitfield() []byte        { return s.all.clone() }
func (s *seedStore) Write(int, []byte) error { return errors.New("seed is read-only") }
func (s *seedStore) Close() error            { s.r.Close(); return nil }
func (s *seedStore) Read(i int) ([]byte, error) {
	if !s.Has(i) {
		return nil, fmt.Errorf("chunk %d out of range", i)
	}
	buf := make([]byte, s.m.ChunkLen(i))
	return buf, s.r.ReadAt(buf, int64(i)*int64(s.m.ChunkSize))
}

// ---------------------------------------------------------------- disk

// diskStore writes the payload into a receiver's output folder. It opens
// every path through an os.Root, so a manifest path or a symlink planted in
// the folder cannot make it write outside. On open it hashes whatever is
// already there, so a restarted receiver resumes without a side file.
type diskStore struct {
	m     *Manifest
	root  *os.Root
	mu    sync.Mutex
	files []*os.File
	have  bitset
	count int
}

// OpenDiskStore prepares outDir for m. Existing files of the right size are
// kept and their valid chunks reused; a file of a different size is an
// error unless overwrite is set.
func OpenDiskStore(m *Manifest, outDir string, overwrite bool) (*diskStore, error) {
	if outDir == "" {
		outDir = "."
	}
	if err := os.MkdirAll(outDir, 0o755); err != nil {
		return nil, err
	}
	root, err := os.OpenRoot(outDir)
	if err != nil {
		return nil, err
	}
	s := &diskStore{m: m, root: root, files: make([]*os.File, len(m.Files)), have: newBitset(m.Chunks())}
	for i, f := range m.Files {
		name := filepath.FromSlash(f.Path)
		if dir := path.Dir(f.Path); dir != "." {
			if err := root.MkdirAll(filepath.FromSlash(dir), 0o755); err != nil {
				s.Close()
				return nil, err
			}
		}
		st, statErr := root.Stat(name)
		switch {
		case statErr == nil && st.Size() != f.Size && !overwrite:
			s.Close()
			return nil, fmt.Errorf("%s already exists with a different size (use --overwrite)", f.Path)
		case statErr == nil && !st.Mode().IsRegular():
			s.Close()
			return nil, fmt.Errorf("%s exists and is not a regular file", f.Path)
		}
		h, err := root.OpenFile(name, os.O_RDWR|os.O_CREATE, 0o644)
		if err != nil {
			s.Close()
			return nil, err
		}
		s.files[i] = h
		if statErr != nil || st.Size() != f.Size {
			if err := h.Truncate(f.Size); err != nil {
				s.Close()
				return nil, err
			}
		}
	}
	// Reuse chunks already on disk (resume after a restart).
	for i := range m.Chunks() {
		data, err := s.Read(i)
		if err == nil && m.Verify(i, data) {
			s.have.set(i)
			s.count++
		}
	}
	return s, nil
}

func (s *diskStore) Has(i int) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.have.get(i)
}

func (s *diskStore) Count() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.count
}

func (s *diskStore) Bitfield() []byte {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.have.clone()
}

func (s *diskStore) Read(i int) ([]byte, error) {
	return readChunk(s.m, i, func(fi int, p []byte, off int64) error {
		_, err := s.files[fi].ReadAt(p, off)
		return err
	})
}

func (s *diskStore) Write(i int, data []byte) error {
	if len(data) != s.m.ChunkLen(i) {
		return errors.New("wrong chunk length")
	}
	if err := walkChunk(s.m, i, func(fi int, part []byte, off int64) error {
		_, err := s.files[fi].WriteAt(part, off)
		return err
	}, append([]byte(nil), data...)); err != nil {
		return err
	}
	s.mu.Lock()
	if !s.have.get(i) {
		s.have.set(i)
		s.count++
	}
	s.mu.Unlock()
	return nil
}

func (s *diskStore) Close() error {
	var errs []error
	for _, f := range s.files {
		if f != nil {
			errs = append(errs, f.Sync(), f.Close())
		}
	}
	if s.root != nil {
		errs = append(errs, s.root.Close())
	}
	return errors.Join(errs...)
}
