package grouptransfer

import (
	"bytes"
	"context"
	"crypto/rand"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/schollz/croc/v11/src/croc"
	"github.com/schollz/croc/v11/src/tcp"
)

type testRelay struct {
	address string
	ports   []string
}

func freePorts(t *testing.T, n int) []string {
	t.Helper()
	var ports []string
	var ls []net.Listener
	for range n {
		l, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		ls = append(ls, l)
		_, port, _ := net.SplitHostPort(l.Addr().String())
		ports = append(ports, port)
	}
	for _, l := range ls {
		_ = l.Close()
	}
	return ports
}

func startRelay(t *testing.T, dataPorts int) testRelay {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	ports := freePorts(t, dataPorts+1)
	var wg sync.WaitGroup
	wg.Go(func() { _ = tcp.RunCtx(ctx, "error", "127.0.0.1", ports[0], "pass123", strings.Join(ports[1:], ",")) })
	for _, p := range ports[1:] {
		wg.Go(func() { _ = tcp.RunCtx(ctx, "error", "127.0.0.1", p, "pass123") })
	}
	t.Cleanup(func() { cancel(); wg.Wait() })
	deadline := time.Now().Add(5 * time.Second)
	for _, p := range ports {
		for {
			c, err := net.DialTimeout("tcp", net.JoinHostPort("127.0.0.1", p), 50*time.Millisecond)
			if err == nil {
				_ = c.Close()
				break
			}
			if time.Now().After(deadline) {
				t.Fatalf("relay port %s not ready", p)
			}
			time.Sleep(10 * time.Millisecond)
		}
	}
	return testRelay{address: net.JoinHostPort("127.0.0.1", ports[0]), ports: ports}
}

func baseOptions(r testRelay) croc.Options {
	return croc.Options{
		RelayAddress:  r.address,
		RelayPorts:    append([]string(nil), r.ports...),
		RelayPassword: "pass123",
		DisableLocal:  true,
		NoPrompt:      true,
		Curve:         "p256",
		Overwrite:     true,
		Transport:     croc.TransportRelay,
	}
}

func receive(ctx context.Context, r testRelay, code, outDir string) error {
	c, err := croc.NewCtx(ctx, croc.Options{
		SharedSecret:  code,
		RelayAddress:  r.address,
		RelayPassword: "pass123",
		DisableLocal:  true,
		NoPrompt:      true,
		Curve:         "p256",
		Overwrite:     true,
		OutDir:        outDir,
	})
	if err != nil {
		return err
	}
	return c.Receive()
}

func writeRandomFile(t *testing.T, dir, name string, size int) string {
	t.Helper()
	data := make([]byte, size)
	_, _ = rand.Read(data)
	p := filepath.Join(dir, name)
	if err := os.WriteFile(p, data, 0o600); err != nil {
		t.Fatal(err)
	}
	return p
}

func newTestManager(t *testing.T, cfg Config, paths ...string) *Manager {
	t.Helper()
	files, empty, folders, err := croc.GetFilesInfo(paths, false, false, nil)
	if err != nil {
		t.Fatal(err)
	}
	m, err := NewManager(cfg, files, empty, folders)
	if err != nil {
		t.Fatal(err)
	}
	return m
}

// One sender, three receivers, each with its own code, PAKE and session.
func TestGroupSendToThreeReceivers(t *testing.T) {
	relay := startRelay(t, 2)
	src := t.TempDir()
	path := writeRandomFile(t, src, "lecture.bin", 3<<20)
	want, _ := os.ReadFile(path)

	var evMu sync.Mutex
	var events []Event
	m := newTestManager(t, Config{
		Base:       baseOptions(relay),
		Policy:     PolicyDRR,
		CacheBytes: 4 << 20,
		OnEvent: func(e Event) {
			evMu.Lock()
			events = append(events, e)
			evMu.Unlock()
		},
	}, path)

	var codes []string
	for range 3 {
		p, err := m.AddPeer("", 1)
		if err != nil {
			t.Fatal(err)
		}
		codes = append(codes, p.Code)
	}
	if codes[0] == codes[1] || codes[1] == codes[2] || codes[0] == codes[2] {
		t.Fatalf("receivers share a code: %v", codes)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	if err := m.Start(ctx); err != nil {
		t.Fatal(err)
	}

	outs := make([]string, 3)
	var wg sync.WaitGroup
	for i, code := range codes {
		outs[i] = t.TempDir()
		wg.Go(func() {
			if err := receive(ctx, relay, code, outs[i]); err != nil {
				t.Errorf("receiver %d: %v", i, err)
			}
		})
	}
	wg.Wait()
	prog, err := m.Wait()
	if err != nil {
		t.Fatalf("group failed: %v\n%s", err, prog.Table())
	}
	for i, out := range outs {
		got, err := os.ReadFile(filepath.Join(out, "lecture.bin"))
		if err != nil || !bytes.Equal(got, want) {
			t.Fatalf("receiver %d got a different file (err %v)", i, err)
		}
	}
	if prog.Completed != 3 {
		t.Fatalf("completed = %d\n%s", prog.Completed, prog.Table())
	}
	if prog.PrepareComputes != 1 || prog.PrepareHits != 2 {
		t.Fatalf("file hashed %d times, reused %d; want 1 and 2", prog.PrepareComputes, prog.PrepareHits)
	}
	if prog.Source.Reads == 0 {
		t.Fatal("shared source served no reads")
	}
	if prog.Source.OpenHandles != 0 {
		t.Fatalf("shared source left %d files open", prog.Source.OpenHandles)
	}
	for _, p := range prog.Peers {
		if p.SentBytes < int64(len(want)) {
			t.Fatalf("%s: sent %d of %d", p.ID, p.SentBytes, len(want))
		}
	}
	evMu.Lock()
	defer evMu.Unlock()
	seen := map[string][]PeerState{}
	for _, e := range events {
		seen[e.PeerID] = append(seen[e.PeerID], e.To)
	}
	for id, states := range seen {
		if states[0] != Authenticated || states[len(states)-1] != Completed {
			t.Fatalf("%s went through %v", id, states)
		}
	}
	t.Log("\n" + prog.Table())
}

// A receiver that never joins fails alone; the others finish.
func TestGroupFaultIsolation(t *testing.T) {
	relay := startRelay(t, 2)
	src := t.TempDir()
	path := writeRandomFile(t, src, "notes.bin", 512<<10)
	want, _ := os.ReadFile(path)

	m := newTestManager(t, Config{
		Base:        baseOptions(relay),
		Policy:      PolicyRoundRobin,
		JoinTimeout: 3 * time.Second,
	}, path)
	a, _ := m.AddPeer("A", 1)
	b, _ := m.AddPeer("B", 1)
	_, _ = m.AddPeer("ghost", 1) // never connects
	c, _ := m.AddPeer("C", 1)

	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	if err := m.Start(ctx); err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	outs := map[string]string{}
	for _, p := range []PeerSnapshot{a, b, c} {
		out := t.TempDir()
		outs[p.ID] = out
		wg.Go(func() {
			if p.ID == "C" {
				// C's sender is removed, so C may wait or error out: only
				// bound it in time and ignore the result.
				cctx, ccancel := context.WithTimeout(ctx, 5*time.Second)
				defer ccancel()
				_ = receive(cctx, relay, p.Code, out)
				return
			}
			if err := receive(ctx, relay, p.Code, out); err != nil {
				t.Errorf("%s: %v", p.ID, err)
			}
		})
	}
	// Removing a peer mid-flight must not disturb the rest either.
	if err := m.RemovePeer("C"); err != nil {
		t.Fatal(err)
	}
	wg.Wait()
	prog, err := m.Wait()
	if err == nil {
		t.Fatal("expected the ghost and the removed peer to be reported")
	}
	states := map[string]PeerState{}
	for _, p := range prog.Peers {
		states[p.ID] = p.State
	}
	if states["A"] != Completed || states["B"] != Completed {
		t.Fatalf("healthy receivers did not finish:\n%s", prog.Table())
	}
	if states["ghost"] != Failed || states["C"] != Failed {
		t.Fatalf("faulty receivers not isolated:\n%s", prog.Table())
	}
	for _, id := range []string{"A", "B"} {
		got, _ := os.ReadFile(filepath.Join(outs[id], "notes.bin"))
		if !bytes.Equal(got, want) {
			t.Fatalf("%s got a different file", id)
		}
	}
}

func TestAddPeerLimitsAndUniqueRooms(t *testing.T) {
	relay := startRelay(t, 1)
	path := writeRandomFile(t, t.TempDir(), "x.bin", 10)
	n := 0
	m := newTestManager(t, Config{
		Base:         baseOptions(relay),
		MaxReceivers: 2,
		NewCode: func() (string, error) {
			n++
			// The first two codes share their room word; the manager must
			// skip the second one.
			return []string{"alpha-bravo-charlie", "alpha-delta-echo", "golf-hotel-india"}[min(n-1, 2)], nil
		},
	}, path)
	p1, err := m.AddPeer("", 1)
	if err != nil {
		t.Fatal(err)
	}
	p2, err := m.AddPeer("", 1)
	if err != nil {
		t.Fatal(err)
	}
	if p2.Code != "golf-hotel-india" {
		t.Fatalf("room collision not avoided: %s then %s", p1.Code, p2.Code)
	}
	if _, err := m.AddPeer("", 1); err != ErrGroupFull {
		t.Fatalf("want ErrGroupFull, got %v", err)
	}
}
