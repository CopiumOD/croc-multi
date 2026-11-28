package peerassist

import (
	"bytes"
	"context"
	"crypto/rand"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/schollz/croc/v11/src/croc"
	"github.com/schollz/croc/v11/src/grouptransfer"
	"github.com/schollz/croc/v11/src/tcp"
)

func startRelay(t *testing.T) string {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	port := fmt.Sprint(l.Addr().(*net.TCPAddr).Port)
	_ = l.Close()
	ctx, cancel := context.WithCancel(context.Background())
	var wg sync.WaitGroup
	wg.Go(func() { _ = tcp.RunCtx(ctx, "error", "127.0.0.1", port, "pass123") })
	t.Cleanup(func() { cancel(); wg.Wait() })
	addr := net.JoinHostPort("127.0.0.1", port)
	deadline := time.Now().Add(5 * time.Second)
	for {
		c, err := net.DialTimeout("tcp", addr, 50*time.Millisecond)
		if err == nil {
			_ = c.Close()
			return addr
		}
		if time.Now().After(deadline) {
			t.Fatal("relay not ready")
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func writeRandomFile(t *testing.T, dir, name string, size int) []byte {
	t.Helper()
	data := make([]byte, size)
	_, _ = rand.Read(data)
	p := filepath.Join(dir, filepath.FromSlash(name))
	_ = os.MkdirAll(filepath.Dir(p), 0o755)
	if err := os.WriteFile(p, data, 0o600); err != nil {
		t.Fatal(err)
	}
	return data
}

func filesOf(t *testing.T, paths ...string) []croc.FileInfo {
	t.Helper()
	files, _, _, err := croc.GetFilesInfo(paths, false, false, nil)
	if err != nil {
		t.Fatal(err)
	}
	return files
}

type receiver struct {
	id  string
	out string
	res JoinResult
	err error
}

// runGroup starts a tracker with n receivers and waits for everything.
func runGroup(t *testing.T, cfg Config, paths []string, n int, joinCfg func(i int, jc *JoinConfig) context.Context) (Report, error, []*receiver) {
	t.Helper()
	tr, err := NewTracker(cfg, filesOf(t, paths...))
	if err != nil {
		t.Fatal(err)
	}
	recs := make([]*receiver, n)
	codes := make([]string, n)
	for i := range n {
		recs[i] = &receiver{id: fmt.Sprintf("R%d", i+1), out: t.TempDir()}
		if codes[i], err = tr.AddPeer(recs[i].id); err != nil {
			t.Fatal(err)
		}
	}
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	if err := tr.Start(ctx); err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	for i := range n {
		jc := JoinConfig{Code: codes[i], Relay: cfg.Relay, RelayPassword: cfg.RelayPassword, OutDir: recs[i].out, ProgressEvery: 100 * time.Millisecond}
		jctx := context.Context(ctx)
		if joinCfg != nil {
			if c := joinCfg(i, &jc); c != nil {
				jctx = c
			}
		}
		wg.Go(func() {
			recs[i].res, recs[i].err = Join(jctx, jc)
		})
	}
	rep, werr := tr.Wait()
	wg.Wait()
	return rep, werr, recs
}

func checkFile(t *testing.T, dir, name string, want []byte) {
	t.Helper()
	got, err := os.ReadFile(filepath.Join(dir, filepath.FromSlash(name)))
	if err != nil {
		t.Fatalf("%s: %v", dir, err)
	}
	if !bytes.Equal(got, want) {
		t.Fatalf("%s/%s differs from the source", dir, name)
	}
}

// Fan-out 2 tree, 6 receivers: every file arrives intact and the sender
// uploads about 2 copies instead of 6.
func TestTreeDistribution(t *testing.T) {
	relay := startRelay(t)
	src := t.TempDir()
	want := writeRandomFile(t, src, "lecture.bin", 4<<20+123)
	cfg := Config{Relay: relay, RelayPassword: "pass123", Topology: "tree", Fanout: 2, ChunkSize: 64 << 10, WaitFor: 6}
	rep, err, recs := runGroup(t, cfg, []string{filepath.Join(src, "lecture.bin")}, 6, nil)
	if err != nil {
		t.Fatal(err)
	}
	for _, r := range recs {
		if r.err != nil {
			t.Fatalf("%s: %v", r.id, r.err)
		}
		checkFile(t, r.out, "lecture.bin", want)
	}
	payload := int64(len(want))
	if rep.SeedUpBytes > 2*payload+2*int64(cfg.ChunkSize)*8 {
		t.Fatalf("sender uploaded %d bytes, expected about 2x payload (%d)", rep.SeedUpBytes, payload)
	}
	if rep.SeedOffload() < 0.6 {
		t.Fatalf("offload %.2f", rep.SeedOffload())
	}
	var forwarded int64
	maxDepth := 0
	for _, p := range rep.Peers {
		forwarded += p.Up
		maxDepth = max(maxDepth, p.Depth)
	}
	if forwarded < 3*payload {
		t.Fatalf("receivers forwarded only %d bytes", forwarded)
	}
	if maxDepth < 2 {
		t.Fatalf("tree has depth %d, want >= 2", maxDepth)
	}
	t.Logf("seed up %.1f MiB for 6 x %.1f MiB, offload %.0f%%, depth %d", float64(rep.SeedUpBytes)/(1<<20), float64(payload)/(1<<20), 100*rep.SeedOffload(), maxDepth)
}

// Folders with several files, including chunks that span files and an
// empty file.
func TestFolderAcrossChunkBoundaries(t *testing.T) {
	relay := startRelay(t)
	src := t.TempDir()
	dir := filepath.Join(src, "course")
	a := writeRandomFile(t, dir, "a.bin", 100_001)
	b := writeRandomFile(t, dir, "sub/b.bin", 70_000)
	e := writeRandomFile(t, dir, "empty.txt", 0)
	cfg := Config{Relay: relay, RelayPassword: "pass123", Topology: "chain", ChunkSize: 32 << 10, WaitFor: 3}
	_, err, recs := runGroup(t, cfg, []string{dir}, 3, nil)
	if err != nil {
		t.Fatal(err)
	}
	for _, r := range recs {
		checkFile(t, r.out, "course/a.bin", a)
		checkFile(t, r.out, "course/sub/b.bin", b)
		checkFile(t, r.out, "course/empty.txt", e)
	}
}

// An intermediate node dies halfway: its children are moved to another
// parent and still finish.
func TestIntermediateNodeDrops(t *testing.T) {
	relay := startRelay(t)
	src := t.TempDir()
	want := writeRandomFile(t, src, "v.bin", 3<<20)
	var mu sync.Mutex
	edges := map[string]string{}
	cfg := Config{
		Relay: relay, RelayPassword: "pass123", Topology: "chain", ChunkSize: 32 << 10,
		WaitFor: 4, SeedRate: 2 << 20, MaxRetries: -1,
		OnTopology: func(parent, child string) {
			mu.Lock()
			edges[child] = parent
			mu.Unlock()
			t.Logf("edge %s -> %s", parent, child)
		},
		OnEvent: func(e grouptransfer.Event) { t.Logf("%s %s -> %s %v", e.PeerID, e.From, e.To, e.Err) },
	}
	// Chain sender -> R1 -> R2 -> R3 -> R4. R2 quits after 1 MiB.
	killCtx, kill := context.WithCancel(context.Background())
	defer kill()
	rep, _, recs := runGroup(t, cfg, []string{filepath.Join(src, "v.bin")}, 4, func(i int, jc *JoinConfig) context.Context {
		if i != 1 {
			return nil
		}
		jc.MaxReconnects = -1
		var once sync.Once
		jc.OnStatus = func(s JoinStatus) {
			if s.DownBytes > 1<<20 {
				once.Do(kill)
			}
		}
		return killCtx
	})
	for _, p := range rep.Peers {
		t.Logf("%s %s parent=%s have=%d down=%d up=%d err=%v", p.ID, p.State, p.Parent, p.Have, p.Down, p.Up, p.Err)
	}
	for _, p := range rep.Peers {
		if p.ID == "R2" {
			continue
		}
		if p.State != grouptransfer.Completed {
			t.Fatalf("%s ended %s: %v", p.ID, p.State, p.Err)
		}
	}
	for i, r := range recs {
		if i != 1 {
			checkFile(t, r.out, "v.bin", want)
		}
	}
	if rep.Reparents == 0 {
		t.Fatal("expected a re-parent")
	}
	mu.Lock()
	defer mu.Unlock()
	if edges["R3"] == "R2" {
		t.Fatalf("R3 still under R2: %v", edges)
	}
}

// A receiver that corrupts everything it forwards: its children detect the
// bad chunks, the tracker moves them and stops using it as a parent, and
// every file is still exact.
func TestCorruptForwarderIsIsolated(t *testing.T) {
	relay := startRelay(t)
	src := t.TempDir()
	want := writeRandomFile(t, src, "v.bin", 2<<20)
	var tampered atomic.Int64
	cfg := Config{Relay: relay, RelayPassword: "pass123", Topology: "tree", Fanout: 2, SeedFanout: 1, ChunkSize: 32 << 10, WaitFor: 4}
	// SeedFanout 1: R1 is the only child of the sender, R2..R4 hang below it.
	rep, err, recs := runGroup(t, cfg, []string{filepath.Join(src, "v.bin")}, 4, func(i int, jc *JoinConfig) context.Context {
		if i == 0 {
			jc.Tamper = func(_ int, d []byte) []byte {
				tampered.Add(1)
				d = append([]byte(nil), d...)
				d[len(d)/2] ^= 0xff
				return d
			}
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	for _, r := range recs {
		checkFile(t, r.out, "v.bin", want)
	}
	var bad int64
	for _, p := range rep.Peers {
		bad += p.Bad
	}
	if tampered.Load() == 0 || bad == 0 {
		t.Fatalf("tamper hook not exercised (tampered %d, detected %d)", tampered.Load(), bad)
	}
	if rep.Reparents == 0 {
		t.Fatal("children of the corrupt node were not moved")
	}
	t.Logf("corrupt chunks detected: %d, re-parents: %d", bad, rep.Reparents)
}

// A sender that corrupts chunks cannot get them accepted either.
func TestManifestRejectsBadChunk(t *testing.T) {
	src := t.TempDir()
	writeRandomFile(t, src, "x.bin", 100_000)
	m, _, err := BuildManifest(filesOf(t, filepath.Join(src, "x.bin")), 32<<10)
	if err != nil {
		t.Fatal(err)
	}
	if m.Chunks() != 4 || m.ChunkLen(3) != 100_000-3*(32<<10) {
		t.Fatalf("chunks %d last %d", m.Chunks(), m.ChunkLen(3))
	}
	if m.Verify(0, make([]byte, 32<<10)) {
		t.Fatal("zero chunk verified")
	}
	bad := *m
	bad.Files = append([]ManifestFile(nil), m.Files...)
	bad.Files[0].Path = "../escape.bin"
	if bad.Validate() == nil {
		t.Fatal("path escaping the output folder accepted")
	}
	if !strings.Contains(fmt.Sprint(m.Validate()), "nil") && m.Validate() != nil {
		t.Fatal(m.Validate())
	}
}

// A receiver restarted on the same folder keeps every chunk it already had.
func TestDiskStoreResume(t *testing.T) {
	src := t.TempDir()
	data := writeRandomFile(t, src, "x.bin", 200_000)
	m, _, err := BuildManifest(filesOf(t, filepath.Join(src, "x.bin")), 32<<10)
	if err != nil {
		t.Fatal(err)
	}
	out := t.TempDir()
	s, err := OpenDiskStore(m, out, false)
	if err != nil {
		t.Fatal(err)
	}
	for _, i := range []int{0, 2, 6} {
		lo := i * m.ChunkSize
		if err := s.Write(i, data[lo:lo+m.ChunkLen(i)]); err != nil {
			t.Fatal(err)
		}
	}
	_ = s.Close()
	s, err = OpenDiskStore(m, out, false)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if s.Count() != 3 || !s.Has(0) || !s.Has(2) || !s.Has(6) || s.Has(1) {
		t.Fatalf("resume found %d chunks", s.Count())
	}
	// A file of another size is not silently overwritten.
	_ = os.WriteFile(filepath.Join(out, "y.bin"), []byte("hello"), 0o600)
	m2 := *m
	m2.Files = []ManifestFile{{Path: "y.bin", Size: m.Total}}
	if _, err := OpenDiskStore(&m2, out, false); err == nil {
		t.Fatal("different-size file accepted without overwrite")
	}
}

func TestTopologyReattachAvoidsCycles(t *testing.T) {
	topo, err := NewTopology("tree", 2, 2)
	if err != nil {
		t.Fatal(err)
	}
	for _, id := range []string{"A", "B", "C", "D", "E", "F", "G"} {
		topo.Attach(id)
	}
	// A has children C,D; C has G... remove A and re-home its subtree.
	orphans := topo.Detach("A")
	if len(orphans) == 0 {
		t.Fatal("A had no children")
	}
	for _, o := range orphans {
		p := topo.Reattach(o, nil)
		for x := p; x != SenderID && x != ""; x = topo.Parent(x) {
			if x == o {
				t.Fatalf("cycle: %s placed under its own subtree (%s)", o, p)
			}
		}
	}
	bad := topo.Parent("D")
	if bad != SenderID {
		for _, c := range topo.MarkUntrusted(bad) {
			if np := topo.Reattach(c, map[string]bool{bad: true}); np == bad {
				t.Fatalf("%s re-attached to untrusted %s", c, bad)
			}
		}
	}
}

// Hybrid: tree plus a backup link from the sender for everyone below the
// first level. Files arrive intact and the backup links carry some data.
func TestHybridTopology(t *testing.T) {
	relay := startRelay(t)
	src := t.TempDir()
	want := writeRandomFile(t, src, "v.bin", 3<<20)
	cfg := Config{Relay: relay, RelayPassword: "pass123", Topology: TopologyHybrid, Fanout: 2, ChunkSize: 32 << 10, WaitFor: 5}
	rep, err, recs := runGroup(t, cfg, []string{filepath.Join(src, "v.bin")}, 5, func(i int, jc *JoinConfig) context.Context {
		jc.UploadLimit = 2 << 20 // slow receivers: the sender fills in
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	for _, r := range recs {
		checkFile(t, r.out, "v.bin", want)
	}
	if len(rep.SeedUpByPeer) <= 2 {
		t.Fatalf("sender served only %v, expected backup links to deeper receivers", rep.SeedUpByPeer)
	}
}
