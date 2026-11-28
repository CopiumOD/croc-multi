package peerassist

import (
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"os"
	"path"
	"path/filepath"
	"strings"
	"sync"

	"github.com/schollz/croc/v11/src/croc"
)

// DefaultChunkSize is the unit of verification and forwarding.
const DefaultChunkSize = 256 << 10

// ManifestFile is one file in the payload's byte stream.
type ManifestFile struct {
	Path   string `json:"path"` // relative, slash separated
	Size   int64  `json:"size"`
	Offset int64  `json:"offset"` // position in the concatenated stream
	Mode   uint32 `json:"mode"`
}

// Manifest describes the payload. The sender sends it to every receiver
// over the receiver's own PAKE channel, so its chunk hashes are trusted and
// every chunk received from any peer can be checked against them.
type Manifest struct {
	Files     []ManifestFile `json:"files"`
	Total     int64          `json:"total"`
	ChunkSize int            `json:"chunk_size"`
	Hashes    [][]byte       `json:"hashes"` // SHA-256 per chunk
	Root      []byte         `json:"root"`   // SHA-256 over all chunk hashes
}

// Chunks returns the number of chunks.
func (m *Manifest) Chunks() int { return len(m.Hashes) }

// ChunkLen returns the byte length of chunk i.
func (m *Manifest) ChunkLen(i int) int {
	start := int64(i) * int64(m.ChunkSize)
	return int(min(int64(m.ChunkSize), m.Total-start))
}

// Verify reports whether data is chunk i.
func (m *Manifest) Verify(i int, data []byte) bool {
	if i < 0 || i >= len(m.Hashes) || len(data) != m.ChunkLen(i) {
		return false
	}
	sum := sha256.Sum256(data)
	return string(sum[:]) == string(m.Hashes[i])
}

// Validate checks a received manifest before it is used to write files.
func (m *Manifest) Validate() error {
	if m.ChunkSize <= 0 || m.ChunkSize > 16<<20 {
		return fmt.Errorf("invalid chunk size %d", m.ChunkSize)
	}
	var off int64
	seen := map[string]bool{}
	for _, f := range m.Files {
		if f.Offset != off || f.Size < 0 {
			return errors.New("manifest offsets are not contiguous")
		}
		if !filepath.IsLocal(filepath.FromSlash(f.Path)) || strings.Contains(f.Path, "\\") {
			return fmt.Errorf("unsafe path in manifest: %q", f.Path)
		}
		key := strings.ToLower(path.Clean(f.Path))
		if seen[key] {
			return fmt.Errorf("duplicate path in manifest: %q", f.Path)
		}
		seen[key] = true
		off += f.Size
	}
	if off != m.Total {
		return errors.New("manifest total does not match files")
	}
	want := int((m.Total + int64(m.ChunkSize) - 1) / int64(m.ChunkSize))
	if len(m.Hashes) != want {
		return fmt.Errorf("manifest has %d chunk hashes, want %d", len(m.Hashes), want)
	}
	h := sha256.New()
	for _, c := range m.Hashes {
		if len(c) != sha256.Size {
			return errors.New("bad chunk hash length")
		}
		h.Write(c)
	}
	if string(h.Sum(nil)) != string(m.Root) {
		return errors.New("manifest root hash mismatch")
	}
	return nil
}

// sourceFile pairs a manifest entry with its path on the sender's disk.
type sourceFile struct {
	ManifestFile
	local string
}

// BuildManifest hashes the files once and returns the manifest and the
// local paths the seed reads from. Symlinks and empty folders are skipped.
func BuildManifest(files []croc.FileInfo, chunkSize int) (*Manifest, []sourceFile, error) {
	if chunkSize <= 0 {
		chunkSize = DefaultChunkSize
	}
	m := &Manifest{ChunkSize: chunkSize}
	var src []sourceFile
	for _, f := range files {
		if !f.Mode.IsRegular() {
			continue
		}
		rel := path.Join(filepath.ToSlash(f.FolderRemote), f.Name)
		rel = strings.TrimPrefix(path.Clean(rel), "./")
		mf := ManifestFile{Path: rel, Size: f.Size, Offset: m.Total, Mode: uint32(f.Mode.Perm())}
		m.Files = append(m.Files, mf)
		src = append(src, sourceFile{ManifestFile: mf, local: filepath.Join(f.FolderSource, f.Name)})
		m.Total += f.Size
	}
	if len(m.Files) == 0 {
		return nil, nil, errors.New("no regular files to send")
	}
	r := newStreamReader(src)
	defer r.Close()
	buf := make([]byte, chunkSize)
	root := sha256.New()
	for off := int64(0); off < m.Total; off += int64(chunkSize) {
		n := int(min(int64(chunkSize), m.Total-off))
		if err := r.ReadAt(buf[:n], off); err != nil {
			return nil, nil, err
		}
		sum := sha256.Sum256(buf[:n])
		m.Hashes = append(m.Hashes, sum[:])
		root.Write(sum[:])
	}
	m.Root = root.Sum(nil)
	return m, src, nil
}

// streamReader reads the concatenated byte stream of the source files.
// It is safe for concurrent use: every upload goroutine of the seed reads
// through it.
type streamReader struct {
	files   []sourceFile
	mu      sync.Mutex
	handles []*os.File
}

func newStreamReader(files []sourceFile) *streamReader {
	return &streamReader{files: files, handles: make([]*os.File, len(files))}
}

func (r *streamReader) ReadAt(p []byte, off int64) error {
	for len(p) > 0 {
		i := fileAt(len(r.files), func(i int) ManifestFile { return r.files[i].ManifestFile }, off)
		if i < 0 {
			return io.ErrUnexpectedEOF
		}
		f := r.files[i]
		h, err := r.handle(i)
		if err != nil {
			return err
		}
		within := off - f.Offset
		n := int(min(int64(len(p)), f.Size-within))
		if _, err := h.ReadAt(p[:n], within); err != nil {
			return fmt.Errorf("read %s: %w", f.Path, err)
		}
		p = p[n:]
		off += int64(n)
	}
	return nil
}

func (r *streamReader) handle(i int) (*os.File, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.handles[i] == nil {
		h, err := os.Open(r.files[i].local)
		if err != nil {
			return nil, err
		}
		r.handles[i] = h
	}
	return r.handles[i], nil
}

func (r *streamReader) Close() {
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, h := range r.handles {
		if h != nil {
			_ = h.Close()
		}
	}
}

// fileAt returns the index of the non-empty file containing stream offset
// off, or -1.
func fileAt(n int, get func(int) ManifestFile, off int64) int {
	lo, hi := 0, n-1
	for lo <= hi {
		mid := (lo + hi) / 2
		f := get(mid)
		switch {
		case off < f.Offset:
			hi = mid - 1
		case off >= f.Offset+f.Size:
			lo = mid + 1
		default:
			return mid
		}
	}
	return -1
}
