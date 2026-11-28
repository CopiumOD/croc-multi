package grouptransfer

import (
	"sync"
	"time"
)

// PeerState is one receiver's position in the group transfer.
type PeerState int

const (
	// Waiting: the code was issued; the receiver has not connected yet.
	Waiting PeerState = iota
	// Authenticated: PAKE finished, the session key is established.
	Authenticated
	// Ready: the receiver accepted the offer and requested data.
	Ready
	// Transferring: file data is flowing to this receiver.
	Transferring
	// Completed: the receiver confirmed every file.
	Completed
	// Disconnected: the session broke; the manager is waiting for the
	// receiver to rejoin with the same code (croc resumes partial files).
	Disconnected
	// Failed: the session ended with an error and no retries remain, or
	// the peer was removed.
	Failed
)

func (s PeerState) String() string {
	switch s {
	case Waiting:
		return "WAITING"
	case Authenticated:
		return "AUTHENTICATED"
	case Ready:
		return "READY"
	case Transferring:
		return "TRANSFERRING"
	case Completed:
		return "COMPLETED"
	case Disconnected:
		return "DISCONNECTED"
	case Failed:
		return "FAILED"
	}
	return "UNKNOWN"
}

// Terminal reports whether the state can no longer change.
func (s PeerState) Terminal() bool { return s == Completed || s == Failed }

// PeerSession is the sender-side record of one receiver. All fields are
// guarded by mu; read them through Snapshot.
type PeerSession struct {
	mu sync.Mutex

	id        string
	code      string
	weight    int
	state     PeerState
	sentBytes int64
	totalSize int64
	attempts  int
	err       error

	joinedAt     time.Time // first PAKE success
	firstByteAt  time.Time
	lastByteAt   time.Time
	completedAt  time.Time
	stateChanged time.Time
}

// PeerSnapshot is a consistent copy of a PeerSession.
type PeerSnapshot struct {
	ID          string
	Code        string
	Weight      int
	State       PeerState
	SentBytes   int64
	TotalSize   int64
	Attempts    int
	Err         error
	JoinedAt    time.Time
	FirstByteAt time.Time
	LastByteAt  time.Time
	CompletedAt time.Time
}

// Percent returns progress in [0, 100].
func (p PeerSnapshot) Percent() float64 {
	if p.TotalSize <= 0 {
		if p.State == Completed {
			return 100
		}
		return 0
	}
	v := float64(p.SentBytes) * 100 / float64(p.TotalSize)
	if v > 100 {
		v = 100
	}
	return v
}

// Throughput returns average bytes/second between the first and last data
// byte, or 0 before any data moved.
func (p PeerSnapshot) Throughput() float64 {
	if p.FirstByteAt.IsZero() || !p.LastByteAt.After(p.FirstByteAt) {
		return 0
	}
	return float64(p.SentBytes) / p.LastByteAt.Sub(p.FirstByteAt).Seconds()
}

func newPeerSession(id, code string, weight int, total int64) *PeerSession {
	if weight < 1 {
		weight = 1
	}
	return &PeerSession{id: id, code: code, weight: weight, totalSize: total, state: Waiting, stateChanged: time.Now()}
}

// Snapshot returns a copy of the session's fields.
func (p *PeerSession) Snapshot() PeerSnapshot {
	p.mu.Lock()
	defer p.mu.Unlock()
	return PeerSnapshot{
		ID: p.id, Code: p.code, Weight: p.weight, State: p.state,
		SentBytes: p.sentBytes, TotalSize: p.totalSize, Attempts: p.attempts, Err: p.err,
		JoinedAt: p.joinedAt, FirstByteAt: p.firstByteAt, LastByteAt: p.lastByteAt,
		CompletedAt: p.completedAt,
	}
}

// validTransition encodes the receiver state machine. Disconnected may go
// back to Authenticated when the receiver rejoins.
func validTransition(from, to PeerState) bool {
	if from == to {
		return false
	}
	if from.Terminal() {
		return false
	}
	switch to {
	case Failed, Disconnected:
		return true
	case Authenticated:
		return from == Waiting || from == Disconnected
	case Ready:
		return from == Authenticated
	case Transferring:
		return from == Ready || from == Authenticated
	case Completed:
		return from == Transferring || from == Ready || from == Authenticated
	case Waiting:
		return from == Disconnected
	}
	return false
}

// setState applies a transition and reports whether it happened.
func (p *PeerSession) setState(to PeerState, err error) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	if !validTransition(p.state, to) {
		return false
	}
	now := time.Now()
	p.state = to
	p.stateChanged = now
	if err != nil {
		p.err = err
	}
	switch to {
	case Authenticated:
		if p.joinedAt.IsZero() {
			p.joinedAt = now
		}
	case Completed:
		p.completedAt = now
		p.err = nil
	}
	return true
}

func (p *PeerSession) addSent(n int) {
	p.mu.Lock()
	now := time.Now()
	if p.firstByteAt.IsZero() {
		p.firstByteAt = now
	}
	p.lastByteAt = now
	p.sentBytes += int64(n)
	p.mu.Unlock()
}

func (p *PeerSession) beginAttempt() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.attempts++
	return p.attempts
}

// currentState returns the state under the lock.
func (p *PeerSession) currentState() PeerState {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.state
}
