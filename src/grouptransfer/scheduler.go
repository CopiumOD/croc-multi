package grouptransfer

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"
)

// Policy selects how the group upload budget is divided between receivers.
type Policy string

const (
	// PolicyNone: one shared limit, first come first served. This is the
	// "N independent croc sessions" baseline with only a global cap.
	PolicyNone Policy = "none"
	// PolicyEqual: each active receiver gets a fixed rate of limit/N. It is
	// not work-conserving: a receiver that cannot use its share wastes it.
	PolicyEqual Policy = "equal"
	// PolicyRoundRobin: one chunk per waiting receiver in turn.
	// Work-conserving; fair in chunks, not in bytes.
	PolicyRoundRobin Policy = "rr"
	// PolicyDRR: Deficit Round Robin. Work-conserving and fair in bytes,
	// with per-receiver weights.
	PolicyDRR Policy = "drr"
)

// ParsePolicy accepts none, equal, rr/roundrobin and drr.
func ParsePolicy(s string) (Policy, error) {
	switch strings.ToLower(strings.TrimSpace(s)) {
	case "", "drr":
		return PolicyDRR, nil
	case "rr", "roundrobin", "round-robin":
		return PolicyRoundRobin, nil
	case "equal", "equalshare", "equal-share":
		return PolicyEqual, nil
	case "none", "fifo":
		return PolicyNone, nil
	}
	return "", fmt.Errorf("unknown scheduler %q (choose none, equal, rr, drr)", s)
}

// ErrSchedulerClosed is returned by Acquire after Close.
var ErrSchedulerClosed = errors.New("scheduler closed")

// ErrPeerUnregistered is returned to waiters of a removed peer.
var ErrPeerUnregistered = errors.New("peer unregistered")

// SchedStats are per-receiver scheduler counters.
type SchedStats struct {
	GrantedBytes int64
	Grants       int64
	Wait         time.Duration // total time spent waiting in Acquire
}

// Scheduler is the Bandwidth Controller: every session asks it for
// permission before sending a chunk. A peer-assisted extension can
// register relaying receivers as additional uploaders.
type Scheduler interface {
	Policy() Policy
	Register(peerID string, weight int)
	Unregister(peerID string)
	// Acquire blocks until peerID may send n bytes.
	Acquire(ctx context.Context, peerID string, n int) error
	Stats() map[string]SchedStats
	Close()
}

// NewScheduler builds a scheduler. limit is the group upload limit in
// bytes/second (0 = unlimited). quantum is the DRR quantum in bytes
// (0 = one chunk).
func NewScheduler(policy Policy, limit int64, quantum int) (Scheduler, error) {
	if quantum <= 0 {
		quantum = ChunkSize
	}
	switch policy {
	case PolicyNone:
		return &fifoScheduler{stats: newStatsTable(), bucket: newTokenBucket(limit)}, nil
	case PolicyEqual:
		return &equalScheduler{stats: newStatsTable(), limit: limit, peers: map[string]*tokenBucket{}}, nil
	case PolicyRoundRobin, PolicyDRR:
		s := &queuedScheduler{
			policy:  policy,
			quantum: quantum,
			bucket:  newTokenBucket(limit),
			byID:    map[string]*peerQueue{},
			wake:    make(chan struct{}, 1),
			closed:  make(chan struct{}),
			stats:   newStatsTable(),
			fresh:   true,
		}
		go s.dispatch()
		return s, nil
	}
	return nil, fmt.Errorf("unknown scheduler policy %q", policy)
}

// ---------------------------------------------------------------- stats

type statsTable struct {
	mu sync.Mutex
	m  map[string]*SchedStats
}

func newStatsTable() *statsTable { return &statsTable{m: map[string]*SchedStats{}} }

func (t *statsTable) record(id string, n int, waited time.Duration) {
	t.mu.Lock()
	s := t.m[id]
	if s == nil {
		s = &SchedStats{}
		t.m[id] = s
	}
	s.GrantedBytes += int64(n)
	s.Grants++
	s.Wait += waited
	t.mu.Unlock()
}

func (t *statsTable) snapshot() map[string]SchedStats {
	t.mu.Lock()
	defer t.mu.Unlock()
	out := make(map[string]SchedStats, len(t.m))
	for k, v := range t.m {
		out[k] = *v
	}
	return out
}

// ---------------------------------------------------------------- none

type fifoScheduler struct {
	stats  *statsTable
	bucket *tokenBucket
}

func (s *fifoScheduler) Policy() Policy               { return PolicyNone }
func (s *fifoScheduler) Register(string, int)         {}
func (s *fifoScheduler) Unregister(string)            {}
func (s *fifoScheduler) Close()                       {}
func (s *fifoScheduler) Stats() map[string]SchedStats { return s.stats.snapshot() }
func (s *fifoScheduler) Acquire(ctx context.Context, id string, n int) error {
	start := time.Now()
	if err := s.bucket.wait(ctx, n); err != nil {
		return err
	}
	s.stats.record(id, n, time.Since(start))
	return nil
}

// ---------------------------------------------------------------- equal

type equalScheduler struct {
	mu     sync.Mutex
	limit  int64
	peers  map[string]*tokenBucket
	stats  *statsTable
	closed bool
}

func (s *equalScheduler) Policy() Policy { return PolicyEqual }

func (s *equalScheduler) rebalanceLocked() {
	if s.limit <= 0 || len(s.peers) == 0 {
		return
	}
	share := float64(s.limit) / float64(len(s.peers))
	for _, b := range s.peers {
		b.setRate(share)
	}
}

func (s *equalScheduler) Register(id string, _ int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, ok := s.peers[id]; ok {
		return
	}
	s.peers[id] = newTokenBucket(max(s.limit, 1))
	s.rebalanceLocked()
}

func (s *equalScheduler) Unregister(id string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.peers, id)
	s.rebalanceLocked()
}

func (s *equalScheduler) Close() {
	s.mu.Lock()
	s.closed = true
	s.mu.Unlock()
}

func (s *equalScheduler) Stats() map[string]SchedStats { return s.stats.snapshot() }

func (s *equalScheduler) Acquire(ctx context.Context, id string, n int) error {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return ErrSchedulerClosed
	}
	b, ok := s.peers[id]
	if !ok {
		s.mu.Unlock()
		return ErrPeerUnregistered
	}
	s.mu.Unlock()
	start := time.Now()
	if s.limit > 0 {
		if err := b.wait(ctx, n); err != nil {
			return err
		}
	}
	s.stats.record(id, n, time.Since(start))
	return nil
}

// ---------------------------------------------------------------- RR / DRR

type request struct {
	n       int
	peer    string
	ctx     context.Context // ends when the caller gives up or the peer leaves
	cancel  context.CancelFunc
	granted chan struct{}
	taken   bool // picked by the dispatcher (guarded by scheduler mu)
	err     error
}

type peerQueue struct {
	id      string
	weight  int
	deficit int
	reqs    []*request
}

// queuedScheduler runs one dispatcher goroutine. Sessions enqueue requests;
// the dispatcher picks the next one by policy, waits for group tokens, then
// grants it. A receiver whose connection is slow has no queued request while
// its worker is blocked in a socket write, so its turn passes to others:
// both RR and DRR are work-conserving.
type queuedScheduler struct {
	policy  Policy
	quantum int
	bucket  *tokenBucket

	mu    sync.Mutex
	order []*peerQueue
	byID  map[string]*peerQueue
	cur   int
	fresh bool // cur has not received its quantum for this visit
	// current is the request the dispatcher is waiting tokens for.
	current *request

	wake      chan struct{}
	closed    chan struct{}
	closeOnce sync.Once
	stats     *statsTable
}

func (s *queuedScheduler) Policy() Policy { return s.policy }

func (s *queuedScheduler) Register(id string, weight int) {
	if weight < 1 {
		weight = 1
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if q, ok := s.byID[id]; ok {
		q.weight = weight
		return
	}
	q := &peerQueue{id: id, weight: weight}
	s.byID[id] = q
	s.order = append(s.order, q)
}

func (s *queuedScheduler) Unregister(id string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	q, ok := s.byID[id]
	if !ok {
		return
	}
	delete(s.byID, id)
	for i, o := range s.order {
		if o == q {
			s.order = append(s.order[:i], s.order[i+1:]...)
			switch {
			case i < s.cur:
				s.cur-- // keep pointing at the same queue
			case i == s.cur:
				s.fresh = true // the next queue starts a new visit
			}
			if s.cur >= len(s.order) {
				s.cur = 0
			}
			break
		}
	}
	for _, r := range q.reqs {
		r.err = ErrPeerUnregistered
		r.taken = true
		r.cancel()
		close(r.granted)
	}
	q.reqs = nil
	if s.current != nil && s.current.peer == id {
		s.current.cancel() // the dispatcher stops waiting tokens for it
	}
}

func (s *queuedScheduler) Close() {
	s.closeOnce.Do(func() { close(s.closed) })
}

func (s *queuedScheduler) Stats() map[string]SchedStats { return s.stats.snapshot() }

func (s *queuedScheduler) Acquire(ctx context.Context, id string, n int) error {
	start := time.Now()
	rctx, rcancel := context.WithCancel(ctx)
	defer rcancel()
	r := &request{n: n, peer: id, ctx: rctx, cancel: rcancel, granted: make(chan struct{})}
	s.mu.Lock()
	select {
	case <-s.closed:
		s.mu.Unlock()
		return ErrSchedulerClosed
	default:
	}
	q, ok := s.byID[id]
	if !ok {
		s.mu.Unlock()
		return ErrPeerUnregistered
	}
	q.reqs = append(q.reqs, r)
	s.mu.Unlock()
	select {
	case s.wake <- struct{}{}:
	default:
	}

	select {
	case <-r.granted:
		if r.err != nil {
			return r.err
		}
		s.stats.record(id, n, time.Since(start))
		return nil
	case <-ctx.Done():
		s.mu.Lock()
		if !r.taken {
			for i, o := range q.reqs {
				if o == r {
					q.reqs = append(q.reqs[:i], q.reqs[i+1:]...)
					break
				}
			}
			r.taken = true
		}
		s.mu.Unlock()
		return ctx.Err()
	case <-s.closed:
		return ErrSchedulerClosed
	}
}

// pickLocked removes and returns the next request, or nil.
func (s *queuedScheduler) pickLocked() *request {
	active := 0
	for _, q := range s.order {
		if len(q.reqs) > 0 {
			active++
		}
	}
	if active == 0 {
		return nil
	}
	for {
		if s.cur >= len(s.order) {
			s.cur = 0
		}
		q := s.order[s.cur]
		if len(q.reqs) == 0 {
			q.deficit = 0 // DRR: an idle queue keeps no credit
			s.advanceLocked()
			continue
		}
		if s.policy == PolicyRoundRobin {
			r := q.reqs[0]
			q.reqs = q.reqs[1:]
			s.advanceLocked()
			return r
		}
		if s.fresh {
			q.deficit += s.quantum * q.weight
			s.fresh = false
		}
		if head := q.reqs[0]; head.n <= q.deficit {
			q.deficit -= head.n
			q.reqs = q.reqs[1:]
			if len(q.reqs) == 0 {
				q.deficit = 0
				s.advanceLocked()
			}
			return head
		}
		s.advanceLocked()
	}
}

func (s *queuedScheduler) advanceLocked() {
	s.cur++
	if s.cur >= len(s.order) {
		s.cur = 0
	}
	s.fresh = true
}

func (s *queuedScheduler) dispatch() {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() {
		<-s.closed
		cancel()
	}()
	for {
		s.mu.Lock()
		r := s.pickLocked()
		if r != nil {
			r.taken = true
			s.current = r
		}
		s.mu.Unlock()
		if r == nil {
			select {
			case <-s.wake:
				continue
			case <-s.closed:
				return
			}
		}
		// Wait for tokens on behalf of r, but give up as soon as r's
		// caller does, so one abandoned request cannot stall the group.
		wctx, wcancel := context.WithCancel(r.ctx)
		stop := context.AfterFunc(ctx, wcancel)
		err := s.bucket.wait(wctx, r.n)
		stop()
		wcancel()
		s.mu.Lock()
		s.current = nil
		s.mu.Unlock()
		if ctx.Err() != nil {
			return
		}
		if err != nil {
			r.err = err
		}
		close(r.granted)
	}
}
