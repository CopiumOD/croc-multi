package peerassist

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/schollz/croc/v11/src/codephrase"
	"github.com/schollz/croc/v11/src/croc"
	"github.com/schollz/croc/v11/src/grouptransfer"
)

// ctrlMsg is every message on a tracker <-> receiver control channel.
type ctrlMsg struct {
	T        string          `json:"t"`
	You      string          `json:"you,omitempty"`
	Manifest *Manifest       `json:"manifest,omitempty"`
	Link     *LinkAssignment `json:"link,omitempty"`
	LinkID   string          `json:"link_id,omitempty"`
	Peer     string          `json:"peer,omitempty"`
	Reason   string          `json:"reason,omitempty"`
	Have     int             `json:"have,omitempty"`
	Down     int64           `json:"down,omitempty"`
	Up       int64           `json:"up,omitempty"`
	Bad      int64           `json:"bad,omitempty"`
}

// Control message types.
const (
	ctrlManifest = "manifest" // T->R
	ctrlLink     = "link"     // T->R add a link
	ctrlUnlink   = "unlink"   // T->R drop a link
	ctrlFinish   = "finish"   // T->R everyone is done
	ctrlProgress = "progress" // R->T
	ctrlDone     = "done"     // R->T every chunk verified
	ctrlLinkDown = "linkdown" // R->T a link failed
)

func sendCtrl(sc *secureConn, m ctrlMsg) error {
	b, err := json.Marshal(m)
	if err != nil {
		return err
	}
	return sc.Send(b)
}

func recvCtrl(sc *secureConn) (ctrlMsg, error) {
	var m ctrlMsg
	b, err := sc.Recv()
	if err != nil {
		return m, err
	}
	return m, json.Unmarshal(b, &m)
}

// Config configures the sender (tracker + seed).
type Config struct {
	Relay         string
	RelayPassword string
	Curve         string // PAKE curve (default p256)

	Topology   string // tree, chain or star
	Fanout     int    // children per receiver (tree)
	SeedFanout int    // children of the sender (tree; default Fanout)
	ChunkSize  int

	// SeedRate limits the sender's upload (bytes/s, 0 = unlimited); the
	// sender's children share it through Policy.
	SeedRate int64
	Policy   grouptransfer.Policy

	MaxReceivers int
	MaxRetries   int           // sessions per receiver after a drop (default 3)
	JoinTimeout  time.Duration // fail receivers that never join

	WaitFor int       // start once this many receivers are connected
	StartAt time.Time // or at this time; whichever first
	OnStart func(ready int, reason string)

	NewCode func() (string, error)
	OnEvent func(grouptransfer.Event)
	// OnTopology, when set, is told about every edge change (parent, child).
	OnTopology func(parent, child string)

	// SeedTamper is a test hook that corrupts chunks the sender serves.
	SeedTamper func(chunk int, data []byte) []byte
}

// PeerReport is one receiver as the tracker sees it.
type PeerReport struct {
	ID          string
	Code        string
	State       grouptransfer.PeerState
	Parent      string
	Depth       int
	Have        int
	Down        int64
	Up          int64
	Bad         int64
	Attempts    int
	Err         error
	JoinedAt    time.Time
	CompletedAt time.Time
}

// Report is the tracker's view of the whole transfer.
type Report struct {
	Peers        []PeerReport
	Chunks       int
	PayloadBytes int64
	SeedUpBytes  int64            // bytes the sender uploaded
	SeedUpByPeer map[string]int64 // per child of the sender
	Started      bool
	StartedAt    time.Time
	StartReason  string
	Elapsed      time.Duration
	Completed    int
	Failed       int
	Reparents    int // children moved to a new parent after a fault
}

// SeedOffload is the share of the star-topology upload (N copies) that the
// receivers carried instead of the sender: 1 - seedUp / (N * payload).
func (r Report) SeedOffload() float64 {
	if r.PayloadBytes == 0 || len(r.Peers) == 0 {
		return 0
	}
	return 1 - float64(r.SeedUpBytes)/float64(int64(len(r.Peers))*r.PayloadBytes)
}

type tpeer struct {
	id, code, room, pass string

	mu          sync.Mutex
	state       grouptransfer.PeerState
	sc          *secureConn
	have        int
	down, up    int64
	bad         int64
	attempts    int
	err         error
	joinedAt    time.Time
	completedAt time.Time
	attached    bool
	parent      string // last parent the tracker gave it
	depth       int    // deepest position it held
	linkFails   int    // link failures since its last progress
}

type linkRec struct {
	parent, child string
}

// Tracker is the sender in peer-assisted mode.
type Tracker struct {
	cfg      Config
	manifest *Manifest
	src      []sourceFile
	topo     *Topology

	mu        sync.Mutex
	order     []string
	peers     map[string]*tpeer
	rooms     map[string]bool
	links     map[string]linkRec
	reparents int
	finished  bool

	seed    *Node
	ctx     context.Context
	cancel  context.CancelFunc
	wg      sync.WaitGroup
	startAt time.Time

	gate       chan struct{}
	gateOnce   sync.Once
	gateAt     time.Time
	gateReason string
}

// NewTracker hashes the files once into a manifest.
func NewTracker(cfg Config, files []croc.FileInfo) (*Tracker, error) {
	if cfg.Curve == "" {
		cfg.Curve = "p256"
	}
	if cfg.MaxReceivers <= 0 {
		cfg.MaxReceivers = 50
	}
	if cfg.MaxRetries == 0 {
		cfg.MaxRetries = 3
	}
	if cfg.MaxRetries < 0 {
		cfg.MaxRetries = 0
	}
	if cfg.NewCode == nil {
		cfg.NewCode = codephrase.Generate
	}
	if cfg.Policy == "" {
		cfg.Policy = grouptransfer.PolicyDRR
	}
	topo, err := NewTopology(cfg.Topology, cfg.Fanout, cfg.SeedFanout)
	if err != nil {
		return nil, err
	}
	m, src, err := BuildManifest(files, cfg.ChunkSize)
	if err != nil {
		return nil, err
	}
	t := &Tracker{
		cfg: cfg, manifest: m, src: src, topo: topo,
		peers: map[string]*tpeer{}, rooms: map[string]bool{}, links: map[string]linkRec{},
		gate: make(chan struct{}),
	}
	if cfg.WaitFor <= 0 && cfg.StartAt.IsZero() {
		t.openGateLocked(0, "")
	}
	return t, nil
}

// Manifest returns the payload description.
func (t *Tracker) Manifest() *Manifest { return t.manifest }

// AddPeer registers a receiver and returns its private code.
func (t *Tracker) AddPeer(id string) (string, error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if id == "" {
		id = fmt.Sprintf("R%d", len(t.order)+1)
	}
	if id == SenderID {
		return "", fmt.Errorf("%q is reserved", id)
	}
	if _, ok := t.peers[id]; ok {
		return "", fmt.Errorf("peer %q already exists", id)
	}
	if len(t.peers) >= t.cfg.MaxReceivers {
		return "", grouptransfer.ErrGroupFull
	}
	for range 64 {
		code, err := t.cfg.NewCode()
		if err != nil {
			return "", err
		}
		parts, err := codephrase.Parse(code)
		if err != nil {
			return "", err
		}
		if t.rooms[parts.RoomName] {
			continue
		}
		t.rooms[parts.RoomName] = true
		t.peers[id] = &tpeer{id: id, code: code, room: parts.RoomName, pass: parts.PAKEPassphrase, state: grouptransfer.Waiting}
		t.order = append(t.order, id)
		if t.ctx != nil {
			t.launch(t.peers[id])
		}
		return code, nil
	}
	return "", errors.New("could not generate a code with an unused relay room")
}

// Start opens every receiver's control room and the sender's seed.
func (t *Tracker) Start(ctx context.Context) error {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.ctx != nil {
		return errors.New("already started")
	}
	if len(t.peers) == 0 {
		return errors.New("add at least one receiver before Start")
	}
	t.ctx, t.cancel = context.WithCancel(ctx)
	t.startAt = time.Now()
	sched, err := grouptransfer.NewScheduler(t.cfg.Policy, t.cfg.SeedRate, 0)
	if err != nil {
		return err
	}
	t.seed = NewNode(t.ctx, NodeConfig{
		ID: SenderID, Manifest: t.manifest, Store: newSeedStore(t.manifest, t.src),
		Relay: t.cfg.Relay, RelayPassword: t.cfg.RelayPassword, Upload: sched,
		Tamper: t.cfg.SeedTamper,
	})
	for _, id := range t.order {
		t.launch(t.peers[id])
	}
	if !t.cfg.StartAt.IsZero() {
		time.AfterFunc(max(time.Until(t.cfg.StartAt), 0), func() { t.openGate("scheduled start time") })
	}
	return nil
}

func (t *Tracker) launch(p *tpeer) {
	t.wg.Add(1)
	go func() {
		defer t.wg.Done()
		t.runPeer(p)
	}()
}

// Wait blocks until every receiver is COMPLETED or FAILED, tells the
// receivers to stop sharing and returns the report.
func (t *Tracker) Wait() (Report, error) {
	t.wg.Wait()
	if t.cancel != nil {
		t.cancel()
	}
	if t.seed != nil {
		t.seed.Close()
		_ = t.seed.cfg.Store.Close()
	}
	r := t.Report()
	var errs []error
	for _, p := range r.Peers {
		if p.State != grouptransfer.Completed {
			err := p.Err
			if err == nil {
				err = errors.New(p.State.String())
			}
			errs = append(errs, fmt.Errorf("%s: %w", p.ID, err))
		}
	}
	return r, errors.Join(errs...)
}

// Stop cancels everything.
func (t *Tracker) Stop() {
	if t.cancel != nil {
		t.cancel()
	}
}

func (t *Tracker) event(p *tpeer, from, to grouptransfer.PeerState, err error) {
	if t.cfg.OnEvent != nil && from != to {
		t.cfg.OnEvent(grouptransfer.Event{Time: time.Now(), PeerID: p.id, From: from, To: to, Err: err})
	}
}

func (t *Tracker) setState(p *tpeer, to grouptransfer.PeerState, err error) {
	p.mu.Lock()
	from := p.state
	if from.Terminal() || from == to {
		p.mu.Unlock()
		return
	}
	p.state = to
	if err != nil {
		p.err = err
	}
	switch to {
	case grouptransfer.Authenticated:
		if p.joinedAt.IsZero() {
			p.joinedAt = time.Now()
		}
	case grouptransfer.Completed:
		p.completedAt = time.Now()
		p.err = nil
	}
	p.mu.Unlock()
	t.event(p, from, to, err)
	if to.Terminal() {
		t.maybeFinish()
	}
}

// runPeer owns one receiver's control channel across reconnects.
func (t *Tracker) runPeer(p *tpeer) {
	for attempt := 1; ; attempt++ {
		p.mu.Lock()
		p.attempts = attempt
		p.mu.Unlock()
		err := t.session(p)
		if t.ctx.Err() != nil {
			if s := t.state(p); !s.Terminal() {
				t.setState(p, grouptransfer.Failed, fmt.Errorf("cancelled: %v", err))
			}
			return
		}
		if t.state(p).Terminal() {
			return
		}
		if errors.Is(err, errJoinTimeout) || attempt > t.cfg.MaxRetries {
			t.setState(p, grouptransfer.Failed, err)
			return
		}
		t.setState(p, grouptransfer.Disconnected, err)
		select {
		case <-time.After(time.Second):
		case <-t.ctx.Done():
		}
	}
}

var errJoinTimeout = errors.New("receiver did not join in time")

func (t *Tracker) state(p *tpeer) grouptransfer.PeerState {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.state
}

func (t *Tracker) session(p *tpeer) error {
	ctx, cancel := context.WithCancel(t.ctx)
	defer cancel()
	c, err := joinRoom(ctx, t.cfg.Relay, t.cfg.RelayPassword, p.room)
	if err != nil {
		return fmt.Errorf("relay: %w", err)
	}
	stopClose := context.AfterFunc(ctx, c.Close)
	defer stopClose()
	defer c.Close()

	joined := make(chan struct{})
	timedOut := false
	if t.cfg.JoinTimeout > 0 {
		timer := time.AfterFunc(t.cfg.JoinTimeout, func() {
			select {
			case <-joined:
			default:
				timedOut = true
				c.Close()
			}
		})
		defer timer.Stop()
	}
	sc, err := controlHandshakeSender(c, p.pass, p.room, t.cfg.Curve)
	close(joined)
	if err != nil {
		if timedOut {
			return errJoinTimeout
		}
		return err
	}
	if err = sendCtrl(sc, ctrlMsg{T: ctrlManifest, You: p.id, Manifest: t.manifest}); err != nil {
		return err
	}
	p.mu.Lock()
	p.sc = sc
	p.mu.Unlock()
	t.setState(p, grouptransfer.Authenticated, nil)
	t.onConnected(p)
	defer t.onLost(p)

	for {
		m, err := recvCtrl(sc)
		if err != nil {
			if t.state(p) == grouptransfer.Completed {
				return nil
			}
			return err
		}
		switch m.T {
		case ctrlProgress, ctrlDone:
			p.mu.Lock()
			if m.Have > p.have {
				p.linkFails = 0
			}
			p.have, p.down, p.up, p.bad = m.Have, m.Down, m.Up, m.Bad
			p.mu.Unlock()
			if m.T == ctrlDone || m.Have == t.manifest.Chunks() {
				t.setState(p, grouptransfer.Completed, nil)
			} else if m.Down > 0 {
				t.setState(p, grouptransfer.Transferring, nil)
			}
		case ctrlLinkDown:
			t.onLinkDown(p.id, m.LinkID, m.Peer, m.Reason)
		}
	}
}

// ---------------------------------------------------------------- gate

func (t *Tracker) openGate(reason string) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.openGateLocked(t.connectedLocked(), reason)
}

func (t *Tracker) openGateLocked(ready int, reason string) {
	t.gateOnce.Do(func() {
		t.gateAt = time.Now()
		t.gateReason = reason
		close(t.gate)
		if reason != "" && t.cfg.OnStart != nil {
			go t.cfg.OnStart(ready, reason)
		}
		// attach everyone already connected, in join order
		for _, id := range t.order {
			p := t.peers[id]
			p.mu.Lock()
			ok := p.sc != nil && !p.attached && !p.state.Terminal()
			p.mu.Unlock()
			if ok {
				t.attachLocked(p)
			}
		}
	})
}

func (t *Tracker) gateOpen() bool {
	select {
	case <-t.gate:
		return true
	default:
		return false
	}
}

func (t *Tracker) connectedLocked() int {
	n := 0
	for _, p := range t.peers {
		p.mu.Lock()
		if p.sc != nil {
			n++
		}
		p.mu.Unlock()
	}
	return n
}

func (t *Tracker) checkGateLocked() {
	if t.gateOpen() || t.cfg.WaitFor <= 0 {
		return
	}
	ready, alive := t.connectedLocked(), 0
	for _, p := range t.peers {
		if t.state(p) != grouptransfer.Failed {
			alive++
		}
	}
	switch {
	case ready >= t.cfg.WaitFor:
		t.openGateLocked(ready, fmt.Sprintf("%d receivers ready", ready))
	case ready > 0 && ready >= alive:
		t.openGateLocked(ready, fmt.Sprintf("%d ready, the others failed", ready))
	}
}

// ---------------------------------------------------------------- topology

func (t *Tracker) onConnected(p *tpeer) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.gateOpen() {
		t.attachLocked(p)
		return
	}
	t.checkGateLocked()
}

func (t *Tracker) attachLocked(p *tpeer) {
	parent := t.topo.Attach(p.id)
	p.mu.Lock()
	p.attached = true
	p.mu.Unlock()
	t.linkLocked(parent, p.id)
	if t.topo.Mode == TopologyHybrid && parent != SenderID {
		t.extraSeedLinkLocked(p.id)
	}
}

// extraSeedLinkLocked adds a direct sender -> id link next to id's tree
// parent (hybrid topology). It is not a tree edge: if it fails it is not
// replaced, and the tree keeps working.
func (t *Tracker) extraSeedLinkLocked(id string) {
	key := make([]byte, 32)
	_, _ = rand.Read(key)
	a := LinkAssignment{ID: randHex(8), Room: "pa-" + randHex(24), Key: key, Backup: true}
	t.links[a.ID] = linkRec{parent: SenderID, child: id}
	toSeed, toChild := a, a
	toSeed.Peer, toSeed.Parent = id, true
	toChild.Peer, toChild.Parent = SenderID, false
	t.deliverLocked(SenderID, ctrlMsg{T: ctrlLink, Link: &toSeed})
	t.deliverLocked(id, ctrlMsg{T: ctrlLink, Link: &toChild})
}

func randHex(n int) string {
	b := make([]byte, n)
	_, _ = rand.Read(b)
	return hex.EncodeToString(b)
}

// linkLocked creates the edge parent -> child and tells both ends.
func (t *Tracker) linkLocked(parent, child string) {
	t.linkLaterLocked(parent, child, 0)
}

// relinkDelay backs off a child whose links keep failing, so a flaky
// parent or a rate-limited relay does not turn into a reconnect storm.
func relinkDelay(fails int) time.Duration {
	if fails <= 1 {
		return 0
	}
	return min(500*time.Millisecond<<min(fails-2, 6), 15*time.Second)
}

// linkLaterLocked records the edge now and tells both ends after delay
// (unless the edge was dropped meanwhile).
func (t *Tracker) linkLaterLocked(parent, child string, delay time.Duration) {
	key := make([]byte, 32)
	_, _ = rand.Read(key)
	id := randHex(8)
	a := LinkAssignment{ID: id, Room: "pa-" + randHex(24), Key: key}
	t.links[id] = linkRec{parent: parent, child: child}
	if p := t.peers[child]; p != nil {
		d := t.topo.Depth(child)
		p.mu.Lock()
		p.parent, p.depth = parent, max(p.depth, d)
		p.mu.Unlock()
	}

	toParent, toChild := a, a
	toParent.Peer, toParent.Parent = child, true
	toChild.Peer, toChild.Parent = parent, false
	deliver := func() {
		t.deliverLocked(parent, ctrlMsg{T: ctrlLink, Link: &toParent})
		t.deliverLocked(child, ctrlMsg{T: ctrlLink, Link: &toChild})
		if t.cfg.OnTopology != nil {
			t.cfg.OnTopology(parent, child)
		}
	}
	if delay <= 0 {
		deliver()
		return
	}
	time.AfterFunc(delay, func() {
		t.mu.Lock()
		defer t.mu.Unlock()
		if _, ok := t.links[id]; ok && !t.finished {
			deliver()
		}
	})
}

func (t *Tracker) deliverLocked(id string, m ctrlMsg) {
	if id == SenderID {
		switch m.T {
		case ctrlLink:
			t.seed.AddLink(*m.Link)
		case ctrlUnlink:
			t.seed.DropLink(m.LinkID)
		}
		return
	}
	p := t.peers[id]
	if p == nil {
		return
	}
	p.mu.Lock()
	sc := p.sc
	p.mu.Unlock()
	if sc != nil {
		go func() { _ = sendCtrl(sc, m) }()
	}
}

// dropLinksLocked removes every link that touches id, telling the other
// end to close its side.
func (t *Tracker) dropLinksLocked(id string, onlyWith string) {
	for lid, rec := range t.links {
		if rec.parent != id && rec.child != id {
			continue
		}
		other := rec.parent
		if other == id {
			other = rec.child
		}
		if onlyWith != "" && other != onlyWith {
			continue
		}
		delete(t.links, lid)
		t.deliverLocked(other, ctrlMsg{T: ctrlUnlink, LinkID: lid})
		t.deliverLocked(id, ctrlMsg{T: ctrlUnlink, LinkID: lid})
	}
}

// onLost handles a receiver whose control channel closed: its children
// move to new parents outside their own subtrees.
func (t *Tracker) onLost(p *tpeer) {
	t.mu.Lock()
	defer t.mu.Unlock()
	p.mu.Lock()
	p.sc = nil
	wasAttached := p.attached
	p.attached = false
	p.mu.Unlock()
	if t.finished {
		return
	}
	if !wasAttached {
		t.checkGateLocked()
		return
	}
	t.dropLinksLocked(p.id, "")
	orphans := t.topo.Detach(p.id)
	for _, o := range orphans {
		np := t.topo.Reattach(o, nil)
		t.reparents++
		t.linkLocked(np, o)
	}
}

// onLinkDown handles a receiver reporting that the link to its parent
// failed while the parent is still connected (for example after bad
// chunks). The child moves to another parent.
func (t *Tracker) onLinkDown(child, linkID, peer, reason string) {
	t.mu.Lock()
	defer t.mu.Unlock()
	rec, ok := t.links[linkID]
	if t.finished || !ok || rec.child != child || t.topo.Parent(child) != rec.parent {
		return // stale: already handled
	}
	if rec.parent != SenderID {
		if pp := t.peers[rec.parent]; pp == nil || t.state(pp) == grouptransfer.Disconnected {
			return // onLost will move the child
		}
	}
	exclude := map[string]bool{}
	if reason == reasonBadChunks {
		exclude[rec.parent] = true
		for _, c := range t.topo.MarkUntrusted(rec.parent) {
			if c != child {
				t.dropLinksLocked(c, rec.parent)
				np := t.topo.Reattach(c, exclude)
				t.reparents++
				t.linkLocked(np, c)
			}
		}
	} else {
		exclude[rec.parent] = rec.parent != SenderID
	}
	t.dropLinksLocked(child, rec.parent)
	np := t.topo.Reattach(child, exclude)
	t.reparents++
	fails := 0
	if p := t.peers[child]; p != nil {
		p.mu.Lock()
		p.linkFails++
		fails = p.linkFails
		p.mu.Unlock()
	}
	t.linkLaterLocked(np, child, relinkDelay(fails))
}

const reasonBadChunks = "bad-chunks"

// maybeFinish tells everyone to stop once every receiver is terminal.
func (t *Tracker) maybeFinish() {
	t.mu.Lock()
	defer t.mu.Unlock()
	for _, p := range t.peers {
		if !t.state(p).Terminal() {
			return
		}
	}
	if t.finished {
		return
	}
	t.finished = true
	for _, id := range t.order {
		t.deliverLocked(id, ctrlMsg{T: ctrlFinish})
	}
	// Give the finish messages a moment, then end every control session.
	go func() {
		time.Sleep(300 * time.Millisecond)
		t.cancel()
	}()
}

// Report returns a snapshot.
func (t *Tracker) Report() Report {
	t.mu.Lock()
	ids := append([]string(nil), t.order...)
	r := Report{Chunks: t.manifest.Chunks(), PayloadBytes: t.manifest.Total, Reparents: t.reparents}
	r.Started = t.gateOpen()
	r.StartedAt, r.StartReason = t.gateAt, t.gateReason
	if !t.startAt.IsZero() {
		r.Elapsed = time.Since(t.startAt)
	}
	seed := t.seed
	t.mu.Unlock()
	if seed != nil {
		st := seed.Stats()
		r.SeedUpBytes, r.SeedUpByPeer = st.UpBytes, st.UpByPeer
	}
	for _, id := range ids {
		t.mu.Lock()
		p := t.peers[id]
		t.mu.Unlock()
		p.mu.Lock()
		pr := PeerReport{
			ID: p.id, Code: p.code, State: p.state, Parent: p.parent, Depth: p.depth,
			Have: p.have, Down: p.down, Up: p.up, Bad: p.bad, Attempts: p.attempts, Err: p.err,
			JoinedAt: p.joinedAt, CompletedAt: p.completedAt,
		}
		p.mu.Unlock()
		switch pr.State {
		case grouptransfer.Completed:
			r.Completed++
		case grouptransfer.Failed:
			r.Failed++
		}
		r.Peers = append(r.Peers, pr)
	}
	return r
}
