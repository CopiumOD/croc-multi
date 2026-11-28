package grouptransfer

import (
	"context"
	"math"
	"sync"
	"testing"
	"time"
)

// drive runs greedy workers per peer for d and returns granted bytes.
func drive(t *testing.T, s Scheduler, workers map[string]int, pause map[string]time.Duration, d time.Duration) map[string]int64 {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), d)
	defer cancel()
	var wg sync.WaitGroup
	for id, n := range workers {
		for range n {
			wg.Go(func() {
				for ctx.Err() == nil {
					if err := s.Acquire(ctx, id, ChunkSize); err != nil {
						return
					}
					if p := pause[id]; p > 0 {
						time.Sleep(p) // a slow link: the socket write blocks
					}
				}
			})
		}
	}
	wg.Wait()
	out := map[string]int64{}
	for id, st := range s.Stats() {
		out[id] = st.GrantedBytes
	}
	return out
}

func jainOf(m map[string]int64, ids ...string) float64 {
	var xs []float64
	for _, id := range ids {
		xs = append(xs, float64(m[id]))
	}
	return JainIndex(xs)
}

func TestSchedulersShareEvenlyUnderGroupLimit(t *testing.T) {
	const limit = 8 << 20 // 8 MiB/s
	for _, pol := range []Policy{PolicyEqual, PolicyRoundRobin, PolicyDRR} {
		t.Run(string(pol), func(t *testing.T) {
			s, err := NewScheduler(pol, limit, 0)
			if err != nil {
				t.Fatal(err)
			}
			defer s.Close()
			for _, id := range []string{"A", "B", "C"} {
				s.Register(id, 1)
			}
			// A has 4 workers, B and C one each: without a scheduler A
			// would take most of the budget.
			got := drive(t, s, map[string]int{"A": 4, "B": 1, "C": 1}, nil, 1500*time.Millisecond)
			total := got["A"] + got["B"] + got["C"]
			if j := jainOf(got, "A", "B", "C"); j < 0.95 {
				t.Fatalf("fairness %.3f, grants %v", j, got)
			}
			if total > int64(limit*8/5)+4*ChunkSize*3 {
				t.Fatalf("group limit exceeded: %d bytes in 1.5s", total)
			}
		})
	}
}

func TestFIFOBaselineIsUnfair(t *testing.T) {
	s, _ := NewScheduler(PolicyNone, 8<<20, 0)
	defer s.Close()
	got := drive(t, s, map[string]int{"A": 4, "B": 1}, nil, time.Second)
	if got["A"] < 2*got["B"] {
		t.Fatalf("expected the 4-worker peer to dominate without scheduling: %v", got)
	}
}

func TestDRRHonoursWeights(t *testing.T) {
	s, _ := NewScheduler(PolicyDRR, 8<<20, 0)
	defer s.Close()
	s.Register("heavy", 2)
	s.Register("light", 1)
	got := drive(t, s, map[string]int{"heavy": 4, "light": 4}, nil, 1500*time.Millisecond)
	ratio := float64(got["heavy"]) / float64(got["light"])
	if math.Abs(ratio-2) > 0.35 {
		t.Fatalf("weight 2:1 gave ratio %.2f (%v)", ratio, got)
	}
}

// A receiver on a slow link cannot use its share. Equal Share wastes it;
// RR and DRR hand it to the others.
func TestWorkConservingVersusEqualShare(t *testing.T) {
	const limit = 8 << 20
	pause := map[string]time.Duration{"slow": 40 * time.Millisecond} // ~0.8 MiB/s
	run := func(pol Policy) int64 {
		s, _ := NewScheduler(pol, limit, 0)
		defer s.Close()
		s.Register("fast", 1)
		s.Register("slow", 1)
		got := drive(t, s, map[string]int{"fast": 2, "slow": 1}, pause, 1500*time.Millisecond)
		return got["fast"]
	}
	equal := run(PolicyEqual)
	drr := run(PolicyDRR)
	if float64(drr) < 1.4*float64(equal) {
		t.Fatalf("DRR fast peer got %d bytes, Equal Share %d: DRR should reuse the idle share", drr, equal)
	}
}

func TestUnregisterReleasesWaiters(t *testing.T) {
	s, _ := NewScheduler(PolicyDRR, 1, 0) // 1 B/s: nothing gets through
	defer s.Close()
	s.Register("A", 1)
	s.Register("B", 1)
	errs := make(chan error, 2)
	go func() { errs <- s.Acquire(context.Background(), "A", ChunkSize) }()
	go func() { errs <- s.Acquire(context.Background(), "A", ChunkSize) }()
	time.Sleep(50 * time.Millisecond)
	s.Unregister("A")
	for range 2 {
		select {
		case <-errs:
		case <-time.After(3 * time.Second):
			t.Fatal("waiter of a removed peer was not released")
		}
	}
	if err := s.Acquire(context.Background(), "A", 1); err != ErrPeerUnregistered {
		t.Fatalf("got %v", err)
	}
}

func TestAcquireHonoursContext(t *testing.T) {
	s, _ := NewScheduler(PolicyRoundRobin, 1, 0)
	defer s.Close()
	s.Register("A", 1)
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	_ = s.Acquire(context.Background(), "A", 2*ChunkSize) // drains the burst
	if err := s.Acquire(ctx, "A", ChunkSize); err == nil {
		t.Fatal("expected context error")
	}
	// The abandoned request must not block the dispatcher for others.
	s2, _ := NewScheduler(PolicyDRR, 1, 0)
	defer s2.Close()
	s2.Register("A", 1)
	s2.Register("B", 1)
	_ = s2.Acquire(context.Background(), "A", 2*ChunkSize)
	stuck, stop := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer stop()
	_ = s2.Acquire(stuck, "A", ChunkSize)
	s2.Unregister("A")
	done := make(chan struct{})
	go func() {
		ctx, c := context.WithTimeout(context.Background(), 200*time.Millisecond)
		defer c()
		_ = s2.Acquire(ctx, "B", 1)
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(3 * time.Second):
		t.Fatal("dispatcher stalled on an abandoned request")
	}
}

func TestParseRateAndPolicy(t *testing.T) {
	cases := map[string]int64{"": 0, "0": 0, "500k": 500 << 10, "10M": 10 << 20, "1g": 1 << 30, "2048": 2048}
	for in, want := range cases {
		got, err := ParseRate(in)
		if err != nil || got != want {
			t.Fatalf("ParseRate(%q) = %d, %v; want %d", in, got, err, want)
		}
	}
	if _, err := ParseRate("fast"); err == nil {
		t.Fatal("want error")
	}
	for in, want := range map[string]Policy{"": PolicyDRR, "RR": PolicyRoundRobin, "equal": PolicyEqual, "none": PolicyNone} {
		if got, err := ParsePolicy(in); err != nil || got != want {
			t.Fatalf("ParsePolicy(%q) = %v, %v", in, got, err)
		}
	}
}

func TestJainIndex(t *testing.T) {
	if j := JainIndex([]float64{5, 5, 5, 5}); math.Abs(j-1) > 1e-9 {
		t.Fatal(j)
	}
	if j := JainIndex([]float64{1, 0, 0, 0}); math.Abs(j-0.25) > 1e-9 {
		t.Fatal(j)
	}
	if JainIndex(nil) != 0 {
		t.Fatal("empty")
	}
}
