package peerassist

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/schollz/croc/v11/src/codephrase"
	"github.com/schollz/croc/v11/src/grouptransfer"
)

// JoinConfig configures a receiver in peer-assisted mode.
type JoinConfig struct {
	Code          string
	Relay         string
	RelayPassword string
	Curve         string // must match the sender (default p256)
	OutDir        string
	Overwrite     bool
	// UploadLimit caps what this receiver forwards to its children
	// (bytes/s, 0 = unlimited).
	UploadLimit int64
	// ProgressEvery is how often progress goes to the sender (default 500ms).
	ProgressEvery time.Duration
	// OnManifest is called once the manifest is verified, before any data.
	OnManifest func(m *Manifest, id string, resumed int)
	// OnStatus is called on every progress tick and at the end.
	OnStatus func(JoinStatus)
	// OnLink reports link changes ("up" / "down") for display.
	OnLink func(event, peer string, parent bool, err error)

	// Tamper is a test hook that corrupts chunks this receiver forwards.
	Tamper func(chunk int, data []byte) []byte
	// MaxReconnects bounds control-channel retries (default 5, -1 = none).
	MaxReconnects int
}

// JoinStatus is a receiver's progress.
type JoinStatus struct {
	ID        string
	Have      int
	Chunks    int
	DownBytes int64
	UpBytes   int64
	BadChunks int64
	Links     int
	Parent    string
	Complete  bool
}

// JoinResult is what Join returns.
type JoinResult struct {
	ID       string
	Manifest *Manifest
	Status   JoinStatus
	Resumed  int // chunks found valid on disk at start
}

// Join connects to the sender with a code, receives the manifest, then
// downloads from its parent and forwards to its children until the sender
// says everyone is done (or ctx ends). The control channel is retried if it
// drops; the output folder doubles as the resume state.
func Join(ctx context.Context, cfg JoinConfig) (JoinResult, error) {
	var res JoinResult
	if cfg.Curve == "" {
		cfg.Curve = "p256"
	}
	if cfg.ProgressEvery <= 0 {
		cfg.ProgressEvery = 500 * time.Millisecond
	}
	switch {
	case cfg.MaxReconnects == 0:
		cfg.MaxReconnects = 5
	case cfg.MaxReconnects < 0:
		cfg.MaxReconnects = 0
	}
	parts, err := codephrase.Parse(cfg.Code)
	if err != nil {
		return res, err
	}

	j := &joiner{cfg: cfg, room: parts.RoomName, pass: parts.PAKEPassphrase}
	defer j.close()
	var lastErr error
	for attempt := 0; attempt <= cfg.MaxReconnects; attempt++ {
		if attempt > 0 {
			select {
			case <-time.After(time.Duration(attempt) * time.Second):
			case <-ctx.Done():
				return j.result(), ctx.Err()
			}
		}
		finished, err := j.session(ctx)
		if finished {
			return j.result(), nil
		}
		if ctx.Err() != nil {
			return j.result(), ctx.Err()
		}
		var fatal fatalError
		if errors.As(err, &fatal) {
			return j.result(), fatal.err
		}
		lastErr = err
		// If we already have everything, losing the sender at the very end
		// (it stops right after everyone is done) is not a failure.
		if j.node != nil && j.node.Complete() && j.sawManifest {
			return j.result(), nil
		}
	}
	return j.result(), fmt.Errorf("lost the sender: %w", lastErr)
}

type fatalError struct{ err error }

func (f fatalError) Error() string { return f.err.Error() }

type joiner struct {
	cfg        JoinConfig
	room, pass string

	mu          sync.Mutex
	id          string
	manifest    *Manifest
	store       *diskStore
	node        *Node
	nodeCancel  context.CancelFunc
	resumed     int
	sawManifest bool
	sc          *secureConn
	parentOf    map[string]string // link id -> peer, for links to our parent
}

func (j *joiner) close() {
	if j.node != nil {
		j.node.Close()
	}
	if j.nodeCancel != nil {
		j.nodeCancel()
	}
	if j.store != nil {
		_ = j.store.Close()
	}
}

func (j *joiner) status() JoinStatus {
	st := JoinStatus{ID: j.id}
	if j.manifest != nil {
		st.Chunks = j.manifest.Chunks()
	}
	if j.node != nil {
		ns := j.node.Stats()
		st.Have, st.DownBytes, st.UpBytes, st.BadChunks, st.Links = ns.Have, ns.DownBytes, ns.UpBytes, ns.BadChunks, ns.Links
		st.Complete = j.node.Complete()
	}
	j.mu.Lock()
	for _, p := range j.parentOf {
		st.Parent = p
	}
	j.mu.Unlock()
	return st
}

func (j *joiner) result() JoinResult {
	st := j.status()
	if j.cfg.OnStatus != nil {
		j.cfg.OnStatus(st)
	}
	return JoinResult{ID: j.id, Manifest: j.manifest, Status: st, Resumed: j.resumed}
}

func (j *joiner) send(m ctrlMsg) {
	j.mu.Lock()
	sc := j.sc
	j.mu.Unlock()
	if sc != nil {
		_ = sendCtrl(sc, m)
	}
}

func (j *joiner) progress(t string) ctrlMsg {
	st := j.node.Stats()
	return ctrlMsg{T: t, Have: st.Have, Down: st.DownBytes, Up: st.UpBytes, Bad: st.BadChunks}
}

// setup runs once, on the first manifest: opens the output and the node.
func (j *joiner) setup(ctx context.Context, id string, m *Manifest) error {
	if err := m.Validate(); err != nil {
		return fatalError{fmt.Errorf("bad manifest: %w", err)}
	}
	if j.manifest != nil {
		if !bytes.Equal(j.manifest.Root, m.Root) || j.id != id {
			return fatalError{errors.New("sender changed the payload between reconnects")}
		}
		return nil
	}
	store, err := OpenDiskStore(m, j.cfg.OutDir, j.cfg.Overwrite)
	if err != nil {
		return fatalError{err}
	}
	j.id, j.manifest, j.store, j.resumed, j.sawManifest = id, m, store, store.Count(), true
	j.parentOf = map[string]string{}
	if j.cfg.OnManifest != nil {
		j.cfg.OnManifest(m, id, j.resumed)
	}
	var up grouptransfer.Scheduler
	if j.cfg.UploadLimit > 0 {
		if up, err = grouptransfer.NewScheduler(grouptransfer.PolicyDRR, j.cfg.UploadLimit, 0); err != nil {
			return fatalError{err}
		}
	}
	nctx, cancel := context.WithCancel(ctx)
	j.nodeCancel = cancel
	j.node = NewNode(nctx, NodeConfig{
		ID: id, Manifest: m, Store: store, Relay: j.cfg.Relay, RelayPassword: j.cfg.RelayPassword,
		Upload: up, Tamper: j.cfg.Tamper,
		OnComplete: func() { j.send(j.progress(ctrlDone)) },
		OnLinkDown: func(linkID, peer string, err error) {
			j.mu.Lock()
			_, wasParent := j.parentOf[linkID]
			delete(j.parentOf, linkID)
			j.mu.Unlock()
			if j.cfg.OnLink != nil && !j.node.Complete() {
				j.cfg.OnLink("down", peer, wasParent, err)
			}
			if !wasParent {
				return // the tracker manages children; nothing to report
			}
			reason := ""
			if err != nil {
				reason = err.Error()
				if strings.Contains(reason, "bad chunks") {
					reason = reasonBadChunks
				}
			}
			j.send(ctrlMsg{T: ctrlLinkDown, LinkID: linkID, Peer: peer, Reason: reason})
		},
	})
	return nil
}

// session runs one control connection. finished reports that the sender
// said the whole group is done.
func (j *joiner) session(ctx context.Context) (finished bool, err error) {
	sctx, cancel := context.WithCancel(ctx)
	defer cancel()
	c, err := joinRoom(sctx, j.cfg.Relay, j.cfg.RelayPassword, j.room)
	if err != nil {
		return false, fmt.Errorf("relay: %w", err)
	}
	stop := context.AfterFunc(sctx, c.Close)
	defer stop()
	defer c.Close()
	sc, err := controlHandshakeReceiver(c, j.pass, j.room, j.cfg.Curve)
	if err != nil {
		if strings.Contains(err.Error(), "wrong code") {
			return false, fatalError{err}
		}
		return false, err
	}
	first, err := recvCtrl(sc)
	if err != nil {
		return false, err
	}
	if first.T != ctrlManifest || first.Manifest == nil || first.You == "" {
		return false, fatalError{errors.New("sender did not send a manifest")}
	}
	if err := j.setup(ctx, first.You, first.Manifest); err != nil {
		return false, err
	}
	j.mu.Lock()
	j.sc = sc
	j.mu.Unlock()
	defer func() {
		j.mu.Lock()
		if j.sc == sc {
			j.sc = nil
		}
		j.mu.Unlock()
	}()
	// A reconnect means the tracker rebuilt our place in the tree: drop
	// the old links, it will send new ones.
	j.node.Close()
	j.mu.Lock()
	clear(j.parentOf)
	j.mu.Unlock()
	if j.node.Complete() {
		_ = sendCtrl(sc, j.progress(ctrlDone))
	} else {
		_ = sendCtrl(sc, j.progress(ctrlProgress))
	}

	go func() {
		tick := time.NewTicker(j.cfg.ProgressEvery)
		defer tick.Stop()
		for {
			select {
			case <-sctx.Done():
				return
			case <-tick.C:
				_ = sendCtrl(sc, j.progress(ctrlProgress))
				if j.cfg.OnStatus != nil {
					j.cfg.OnStatus(j.status())
				}
			}
		}
	}()

	for {
		m, err := recvCtrl(sc)
		if err != nil {
			return false, err
		}
		switch m.T {
		case ctrlLink:
			if m.Link == nil {
				continue
			}
			a := *m.Link
			// Parent == true means we are the parent end of this edge.
			if !a.Parent {
				j.mu.Lock()
				j.parentOf[a.ID] = a.Peer
				j.mu.Unlock()
			}
			if j.cfg.OnLink != nil {
				j.cfg.OnLink("up", a.Peer, !a.Parent, nil)
			}
			j.node.AddLink(a)
		case ctrlUnlink:
			j.mu.Lock()
			delete(j.parentOf, m.LinkID) // planned: not a fault to report
			j.mu.Unlock()
			j.node.DropLink(m.LinkID)
		case ctrlFinish:
			if !j.node.Complete() {
				_ = sendCtrl(sc, j.progress(ctrlProgress))
				return false, fatalError{errors.New("the sender ended the transfer before this receiver had every chunk")}
			}
			_ = sendCtrl(sc, j.progress(ctrlDone))
			return true, nil
		}
	}
}
