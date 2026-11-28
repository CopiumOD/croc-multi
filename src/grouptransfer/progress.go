package grouptransfer

import (
	"fmt"
	"strings"
	"time"
)

// GroupProgress is the Progress Monitor's view of the whole group.
type GroupProgress struct {
	Peers     []PeerSnapshot
	TotalSize int64 // one copy of the payload
	SentBytes int64 // all receivers together
	Elapsed   time.Duration
	Completed int
	Failed    int
	Active    int

	// Start gate: Started is false while data is held back.
	Started     bool
	StartedAt   time.Time
	StartReason string
	Ready       int // receivers that have reached READY at least once
	WaitFor     int
	StartAt     time.Time // scheduled start, zero if none

	// Fairness is Jain's index over the average throughput of receivers
	// that have received data (1 = perfectly even).
	Fairness float64

	Policy          Policy
	Sched           map[string]SchedStats
	Source          SourceStats
	PrepareComputes int64
	PrepareHits     int64
}

// Progress returns a snapshot.
func (m *Manager) Progress() GroupProgress {
	m.mu.Lock()
	ids := append([]string(nil), m.order...)
	peers := make([]*PeerSession, len(ids))
	for i, id := range ids {
		peers[i] = m.peers[id]
	}
	start := m.startAt
	m.mu.Unlock()

	g := GroupProgress{TotalSize: m.totalSize, Policy: m.sched.Policy(), Sched: m.sched.Stats()}
	if !start.IsZero() {
		g.Elapsed = time.Since(start)
	}
	var rates []float64
	for _, p := range peers {
		s := p.Snapshot()
		g.Peers = append(g.Peers, s)
		g.SentBytes += s.SentBytes
		switch s.State {
		case Completed:
			g.Completed++
		case Failed:
			g.Failed++
		default:
			g.Active++
		}
		if r := s.Throughput(); r > 0 {
			rates = append(rates, r)
		}
	}
	g.Fairness = JainIndex(rates)
	g.Started, g.StartedAt, g.StartReason = m.Started()
	m.mu.Lock()
	g.Ready = len(m.readySeen)
	m.mu.Unlock()
	g.WaitFor = m.cfg.WaitFor
	g.StartAt = m.cfg.StartAt
	if m.source != nil {
		g.Source = m.source.Stats()
	}
	g.PrepareComputes, g.PrepareHits = m.prepare.Stats()
	return g
}

// JainIndex computes (Σx)² / (n·Σx²). It returns 0 for no samples.
func JainIndex(xs []float64) float64 {
	if len(xs) == 0 {
		return 0
	}
	var sum, sq float64
	for _, x := range xs {
		sum += x
		sq += x * x
	}
	if sq == 0 {
		return 0
	}
	return sum * sum / (float64(len(xs)) * sq)
}

// Table renders the group as plain text.
func (g GroupProgress) Table() string {
	var b strings.Builder
	fmt.Fprintf(&b, "%-8s %-14s %7s %12s %12s  %s\n", "PEER", "STATE", "PROG", "SENT", "AVG/s", "CODE")
	for _, p := range g.Peers {
		state := p.State.String()
		if p.Attempts > 1 {
			state += fmt.Sprintf("#%d", p.Attempts)
		}
		fmt.Fprintf(&b, "%-8s %-14s %6.1f%% %12s %12s  %s\n",
			p.ID, state, p.Percent(), humanBytes(float64(p.SentBytes)), humanBytes(p.Throughput()), p.Code)
		if p.Err != nil && (p.State == Failed || p.State == Disconnected) {
			fmt.Fprintf(&b, "         └ %v\n", p.Err)
		}
	}
	fmt.Fprintf(&b, "done %d/%d, failed %d, sent %s in %s, scheduler %s, fairness %.3f\n",
		g.Completed, len(g.Peers), g.Failed, humanBytes(float64(g.SentBytes)),
		g.Elapsed.Round(time.Second), g.Policy, g.Fairness)
	fmt.Fprintf(&b, "hash: %d computed, %d reused; source: %d reads, %d cache hits, %d coalesced, %d disk reads\n",
		g.PrepareComputes, g.PrepareHits, g.Source.Reads, g.Source.CacheHits, g.Source.Coalesced, g.Source.DiskReads)
	return b.String()
}

func humanBytes(v float64) string {
	units := []string{"B", "KiB", "MiB", "GiB", "TiB"}
	i := 0
	for v >= 1024 && i < len(units)-1 {
		v /= 1024
		i++
	}
	return fmt.Sprintf("%.1f %s", v, units[i])
}
