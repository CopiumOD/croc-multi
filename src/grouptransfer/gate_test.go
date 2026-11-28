package grouptransfer

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"
)

// runGateGroup starts a group, launches receivers after the given delays
// and returns the final progress.
func runGateGroup(t *testing.T, cfg Config, delays []time.Duration) GroupProgress {
	t.Helper()
	relay := startRelay(t, 2)
	path := writeRandomFile(t, t.TempDir(), "slides.bin", 1<<20)
	want, _ := os.ReadFile(path)
	cfg.Base = baseOptions(relay)
	m := newTestManager(t, cfg, path)
	var peers []PeerSnapshot
	for range delays {
		p, err := m.AddPeer("", 1)
		if err != nil {
			t.Fatal(err)
		}
		peers = append(peers, p)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()
	if err := m.Start(ctx); err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	for i, d := range delays {
		if d < 0 {
			continue // never joins
		}
		out := t.TempDir()
		wg.Go(func() {
			time.Sleep(d)
			if err := receive(ctx, relay, peers[i].Code, out); err != nil {
				t.Errorf("%s: %v", peers[i].ID, err)
				return
			}
			got, _ := os.ReadFile(filepath.Join(out, "slides.bin"))
			if !bytes.Equal(got, want) {
				t.Errorf("%s got a different file", peers[i].ID)
			}
		})
	}
	wg.Wait()
	prog, _ := m.Wait()
	return prog
}

// No receiver gets data before the last of the N required receivers is
// ready; the early ones wait connected (including idle time on the relay).
func TestWaitForHoldsDataUntilEnoughReceivers(t *testing.T) {
	prog := runGateGroup(t, Config{WaitFor: 3, Policy: PolicyDRR},
		[]time.Duration{0, 2 * time.Second, 6 * time.Second})
	if prog.Completed != 3 || !prog.Started {
		t.Fatalf("group did not finish:\n%s", prog.Table())
	}
	var lastJoin time.Time
	for _, p := range prog.Peers {
		if p.JoinedAt.After(lastJoin) {
			lastJoin = p.JoinedAt
		}
	}
	for _, p := range prog.Peers {
		if p.FirstByteAt.Before(prog.StartedAt) || p.FirstByteAt.Before(lastJoin) {
			t.Fatalf("%s got data at %v, before the gate (%v) / last join (%v)",
				p.ID, p.FirstByteAt, prog.StartedAt, lastJoin)
		}
	}
	if prog.StartReason != "3 receivers ready" {
		t.Fatalf("reason %q", prog.StartReason)
	}
}

func TestStartAtHoldsDataUntilScheduledTime(t *testing.T) {
	start := time.Now().Add(4 * time.Second)
	prog := runGateGroup(t, Config{StartAt: start}, []time.Duration{0, 0})
	if prog.Completed != 2 {
		t.Fatalf("group did not finish:\n%s", prog.Table())
	}
	for _, p := range prog.Peers {
		if p.FirstByteAt.Before(start) {
			t.Fatalf("%s got data %v before the scheduled start", p.ID, start.Sub(p.FirstByteAt))
		}
	}
	if prog.StartReason != "scheduled start time" {
		t.Fatalf("reason %q", prog.StartReason)
	}
}

// A receiver that never joins must not hold the others forever.
func TestWaitForLowersBarWhenReceiverFails(t *testing.T) {
	prog := runGateGroup(t, Config{WaitFor: 3, JoinTimeout: 3 * time.Second},
		[]time.Duration{0, 0, -1})
	if prog.Completed != 2 || prog.Failed != 1 {
		t.Fatalf("want 2 completed and 1 failed:\n%s", prog.Table())
	}
	if prog.StartReason != "2 ready, the others failed" {
		t.Fatalf("reason %q", prog.StartReason)
	}
}
