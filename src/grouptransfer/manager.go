package grouptransfer

import (
	"context"
	"errors"
	"fmt"
	"os"
	"sync"
	"time"

	"github.com/schollz/croc/v11/src/codephrase"
	"github.com/schollz/croc/v11/src/croc"
)

// Config configures a group transfer.
type Config struct {
	// Base is the template for every sender session (relay address, ports,
	// password, curve, transport, compression, hash algorithm...). The
	// manager overrides SharedSecret, IsSender and the options that cannot
	// work with several concurrent sessions (clipboard, QR code, stdout).
	Base croc.Options

	// MaxReceivers caps AddPeer (default 10).
	MaxReceivers int

	// GlobalRate is the group upload limit in bytes/second (0 = unlimited).
	// Base.ThrottleUpload, if set, still applies per session on top of it.
	GlobalRate int64
	// Policy selects the bandwidth scheduler (default DRR).
	Policy Policy
	// Quantum is the DRR quantum in bytes (default one chunk, 32 KiB).
	Quantum int

	// CacheBytes sizes the shared chunk cache (0 = no cache; reads are
	// still coalesced and file handles still shared).
	CacheBytes int64
	// DisableSharedSource makes each session read its own file handle, as
	// upstream croc does. Useful as an experimental baseline.
	DisableSharedSource bool
	// DisableSharedPrepare makes each session hash files itself, as
	// upstream croc does. Useful as an experimental baseline.
	DisableSharedPrepare bool

	// MaxRetries is how many new sessions a receiver gets after its session
	// fails (it rejoins with the same code; croc resumes partial files).
	// Default 3; negative means no retries.
	MaxRetries int
	// RetryDelay is the pause before a failed receiver's next session.
	RetryDelay time.Duration
	// JoinTimeout fails a receiver that has not finished PAKE within this
	// time of its session starting (0 = wait forever).
	JoinTimeout time.Duration

	// NewCode returns a fresh code phrase. Default: codephrase.Generate.
	// The manager rejects codes whose relay room collides with another
	// receiver's.
	NewCode func() (string, error)

	// Start gate. Receivers may join, run PAKE and accept the offer at any
	// time, but no file data moves until the gate opens. With neither field
	// set the gate is open from the start (each receiver starts at once).
	// With both set, whichever condition comes first opens it. Once open it
	// stays open: later receivers start as soon as they are ready.
	//
	// WaitFor opens the gate once this many receivers are READY (joined and
	// accepted). Receivers that end FAILED while waiting lower the bar to
	// the ones still alive.
	WaitFor int
	// StartAt opens the gate at this time, with whoever is ready.
	StartAt time.Time
	// OnStart, when set, is called once when the gate opens with the number
	// of ready receivers and the reason.
	OnStart func(ready int, reason string)

	// OnEvent, when set, receives every receiver state change.
	OnEvent func(Event)
}

// Event is one receiver state change.
type Event struct {
	Time   time.Time
	PeerID string
	From   PeerState
	To     PeerState
	Err    error
}

// ErrGroupFull is returned by AddPeer once MaxReceivers peers exist.
var ErrGroupFull = errors.New("group is full")

// Manager is the Multi-Receiver Transfer Manager.
type Manager struct {
	cfg          Config
	files        []croc.FileInfo
	emptyFolders []croc.FileInfo
	totalFolders int
	totalSize    int64

	sched   Scheduler
	source  *SharedSource
	prepare *PrepareCache

	mu      sync.Mutex
	order   []string
	peers   map[string]*PeerSession
	cancels map[string]context.CancelFunc
	rooms   map[string]string // relay room -> peer id
	ctx     context.Context
	cancel  context.CancelFunc
	started bool
	startAt time.Time
	wg      sync.WaitGroup

	// start gate (WaitFor)
	gate       chan struct{}
	gateOnce   sync.Once
	readySeen  map[string]bool
	gateAt     time.Time
	gateReason string
}

// NewManager prepares a group for the given files (as returned by
// croc.GetFilesInfo).
func NewManager(cfg Config, files, emptyFolders []croc.FileInfo, totalFolders int) (*Manager, error) {
	if len(files) == 0 && len(emptyFolders) == 0 {
		return nil, errors.New("nothing to send")
	}
	if cfg.MaxReceivers <= 0 {
		cfg.MaxReceivers = 10
	}
	if cfg.Policy == "" {
		cfg.Policy = PolicyDRR
	}
	if cfg.MaxRetries == 0 {
		cfg.MaxRetries = 3
	}
	if cfg.MaxRetries < 0 {
		cfg.MaxRetries = 0
	}
	if cfg.RetryDelay <= 0 {
		cfg.RetryDelay = time.Second
	}
	if cfg.NewCode == nil {
		cfg.NewCode = codephrase.Generate
	}
	sched, err := NewScheduler(cfg.Policy, cfg.GlobalRate, cfg.Quantum)
	if err != nil {
		return nil, err
	}
	m := &Manager{
		cfg:          cfg,
		files:        files,
		emptyFolders: emptyFolders,
		totalFolders: totalFolders,
		sched:        sched,
		prepare:      NewPrepareCache(),
		peers:        map[string]*PeerSession{},
		cancels:      map[string]context.CancelFunc{},
		rooms:        map[string]string{},
		gate:         make(chan struct{}),
		readySeen:    map[string]bool{},
	}
	if cfg.WaitFor <= 0 && cfg.StartAt.IsZero() {
		m.openGateLocked(0, "")
	}
	if !cfg.DisableSharedSource {
		m.source = NewSharedSource(cfg.CacheBytes)
	}
	for _, f := range files {
		m.totalSize += f.Size
	}
	return m, nil
}

// TotalSize is the byte size of one copy of the payload.
func (m *Manager) TotalSize() int64 { return m.totalSize }

// Scheduler exposes the bandwidth scheduler.
func (m *Manager) Scheduler() Scheduler { return m.sched }

// AddPeer registers a receiver, issues its private code and, if the group
// is already running, starts its session at once (late join).
func (m *Manager) AddPeer(id string, weight int) (PeerSnapshot, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if id == "" {
		id = fmt.Sprintf("R%d", len(m.order)+1)
	}
	if _, ok := m.peers[id]; ok {
		return PeerSnapshot{}, fmt.Errorf("peer %q already exists", id)
	}
	if len(m.peers) >= m.cfg.MaxReceivers {
		return PeerSnapshot{}, ErrGroupFull
	}
	code, room, err := m.uniqueCodeLocked()
	if err != nil {
		return PeerSnapshot{}, err
	}
	p := newPeerSession(id, code, weight, m.totalSize)
	m.peers[id] = p
	m.order = append(m.order, id)
	m.rooms[room] = id
	m.sched.Register(id, p.weight)
	if m.started {
		m.launchLocked(p)
	}
	return p.Snapshot(), nil
}

func (m *Manager) uniqueCodeLocked() (code, room string, err error) {
	for range 64 {
		code, err = m.cfg.NewCode()
		if err != nil {
			return "", "", fmt.Errorf("generate code: %w", err)
		}
		parts, err := codephrase.Parse(code)
		if err != nil {
			return "", "", fmt.Errorf("generated code is invalid: %w", err)
		}
		if _, taken := m.rooms[parts.RoomName]; !taken {
			return code, parts.RoomName, nil
		}
	}
	return "", "", errors.New("could not generate a code with an unused relay room")
}

// RemovePeer cancels one receiver's session. Other receivers continue.
func (m *Manager) RemovePeer(id string) error {
	m.mu.Lock()
	p, ok := m.peers[id]
	cancel := m.cancels[id]
	m.mu.Unlock()
	if !ok {
		return fmt.Errorf("unknown peer %q", id)
	}
	if cancel != nil {
		cancel()
	}
	m.transition(p, Failed, errors.New("removed by sender"))
	return nil
}

// Peer returns one receiver's snapshot.
func (m *Manager) Peer(id string) (PeerSnapshot, bool) {
	m.mu.Lock()
	p, ok := m.peers[id]
	m.mu.Unlock()
	if !ok {
		return PeerSnapshot{}, false
	}
	return p.Snapshot(), true
}

// Start launches one independent session per registered receiver.
func (m *Manager) Start(ctx context.Context) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.started {
		return errors.New("group already started")
	}
	if len(m.peers) == 0 {
		return errors.New("add at least one receiver before Start")
	}
	m.ctx, m.cancel = context.WithCancel(ctx)
	m.started = true
	m.startAt = time.Now()
	for _, id := range m.order {
		m.launchLocked(m.peers[id])
	}
	if !m.cfg.StartAt.IsZero() {
		time.AfterFunc(max(time.Until(m.cfg.StartAt), 0), func() {
			m.mu.Lock()
			defer m.mu.Unlock()
			m.openGateLocked(len(m.readySeen), "scheduled start time")
		})
	}
	return nil
}

// Started reports whether the start gate is open, when and why it opened.
func (m *Manager) Started() (open bool, at time.Time, reason string) {
	select {
	case <-m.gate:
		m.mu.Lock()
		defer m.mu.Unlock()
		return true, m.gateAt, m.gateReason
	default:
		return false, time.Time{}, ""
	}
}

// waitGate blocks a session's data until the group may start.
func (m *Manager) waitGate(ctx context.Context) error {
	select {
	case <-m.gate:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (m *Manager) openGateLocked(ready int, reason string) {
	m.gateOnce.Do(func() {
		m.gateAt = time.Now()
		m.gateReason = reason
		close(m.gate)
		if reason != "" && m.cfg.OnStart != nil {
			go m.cfg.OnStart(ready, reason)
		}
	})
}

// checkGate opens the gate once WaitFor receivers are ready, or once every
// receiver that has not failed is ready.
func (m *Manager) checkGate() {
	if m.cfg.WaitFor <= 0 {
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	ready := len(m.readySeen)
	alive := 0
	for _, p := range m.peers {
		if p.currentState() != Failed {
			alive++
		}
	}
	switch {
	case ready >= m.cfg.WaitFor:
		m.openGateLocked(ready, fmt.Sprintf("%d receivers ready", ready))
	case ready > 0 && ready >= alive:
		m.openGateLocked(ready, fmt.Sprintf("%d ready, the others failed", ready))
	case m.cfg.StartAt.IsZero() && alive == 0:
		m.openGateLocked(0, "every receiver failed")
	}
}

func (m *Manager) markReady(id string) {
	m.mu.Lock()
	m.readySeen[id] = true
	m.mu.Unlock()
	m.checkGate()
}

func (m *Manager) launchLocked(p *PeerSession) {
	ctx, cancel := context.WithCancel(m.ctx)
	m.cancels[p.id] = cancel
	m.wg.Add(1)
	go func() {
		defer m.wg.Done()
		defer cancel()
		m.runPeer(ctx, p)
	}()
}

// Wait blocks until every receiver is Completed or Failed, then releases
// shared resources. It returns the final progress and the joined errors of
// failed receivers.
func (m *Manager) Wait() (GroupProgress, error) {
	m.wg.Wait()
	m.sched.Close()
	if m.source != nil {
		_ = m.source.Close()
	}
	prog := m.Progress()
	var errs []error
	for _, p := range prog.Peers {
		if p.State != Completed {
			err := p.Err
			if err == nil {
				err = errors.New(p.State.String())
			}
			errs = append(errs, fmt.Errorf("%s: %w", p.ID, err))
		}
	}
	return prog, errors.Join(errs...)
}

// Stop cancels every session.
func (m *Manager) Stop() {
	m.mu.Lock()
	cancel := m.cancel
	m.mu.Unlock()
	if cancel != nil {
		cancel()
	}
}

func (m *Manager) transition(p *PeerSession, to PeerState, err error) {
	from := p.currentState()
	if !p.setState(to, err) {
		return
	}
	if m.cfg.OnEvent != nil {
		m.cfg.OnEvent(Event{Time: time.Now(), PeerID: p.id, From: from, To: to, Err: err})
	}
	switch to {
	case Ready:
		m.markReady(p.id)
	case Failed:
		m.checkGate()
	}
}

// sessionOptions builds one receiver's croc options with the group hooks.
func (m *Manager) sessionOptions(p *PeerSession) croc.Options {
	o := m.cfg.Base
	o.IsSender = true
	o.SharedSecret = p.code
	o.DisableClipboard = true
	o.ExtendedClipboard = false
	o.ShowQrCode = false
	o.Stdout = false
	o.Ask = false
	o.NoPrompt = true
	o.RelayPorts = append([]string(nil), m.cfg.Base.RelayPorts...)
	o.Exclude = append([]string(nil), m.cfg.Base.Exclude...)
	o.ExcludeFile = append([]string(nil), m.cfg.Base.ExcludeFile...)
	id := p.id
	hooks := &croc.GroupHooks{
		AcquireSend: func(ctx context.Context, n int) error {
			if err := m.waitGate(ctx); err != nil {
				return err
			}
			return m.sched.Acquire(ctx, id, n)
		},
		OnChunkSent: func(n int) {
			p.addSent(n)
			if s := p.currentState(); s == Ready || s == Authenticated {
				m.transition(p, Transferring, nil)
			}
		},
		OnStage: func(stage croc.GroupStage) {
			switch stage {
			case croc.GroupStageSecured:
				m.transition(p, Authenticated, nil)
			case croc.GroupStageReady:
				m.transition(p, Ready, nil)
			case croc.GroupStageTransferring:
				// The first chunk marks Transferring; a session with
				// nothing left to send goes straight to Completed.
			}
		},
	}
	if !m.cfg.DisableSharedPrepare {
		hooks.PrepareFile = m.prepare.Prepare
	}
	if m.source != nil {
		hooks.ReadAt = m.source.ReadAt
	}
	o.Group = hooks
	return o
}

// sourcePaths lists the regular files a session reads.
func (m *Manager) sourcePaths() []string {
	var paths []string
	for _, f := range m.files {
		if f.Mode.IsRegular() && f.Size > 0 && f.Symlink == "" && f.Mode&os.ModeSymlink == 0 {
			paths = append(paths, f.FolderSource+string(os.PathSeparator)+f.Name)
		}
	}
	return paths
}
