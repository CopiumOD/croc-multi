package peerassist

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"

	"github.com/schollz/croc/v11/src/grouptransfer"
)

// Link message types (first byte of every decrypted link frame).
const (
	msgHello    byte = 1 // node id
	msgBitfield byte = 2 // bitset
	msgHave     byte = 3 // uint32 chunk
	msgRequest  byte = 4 // uint32 chunk
	msgPiece    byte = 5 // uint32 chunk + data
	msgReject   byte = 6 // uint32 chunk the peer does not have
)

// LinkAssignment is one tree edge, created by the tracker and delivered to
// both ends over their own PAKE channels.
type LinkAssignment struct {
	ID     string `json:"id"`
	Room   string `json:"room"` // relay room both ends join
	Key    []byte `json:"key"`  // 32 random bytes, unique to this link
	Peer   string `json:"peer"` // id of the other end
	Parent bool   `json:"parent"`
	// Backup marks a hybrid-topology link from the sender that only fills
	// in: the child asks it for chunks from the end of the payload while
	// the tree streams from the start, and the sender serves it at a low
	// scheduler weight.
	Backup bool `json:"backup,omitempty"`
}

// Scheduler weights for the links a node serves.
const (
	treeWeight   = 8
	backupWeight = 1
)

// NodeConfig configures one participant's data plane.
type NodeConfig struct {
	ID            string
	Manifest      *Manifest
	Store         Store
	Relay         string
	RelayPassword string
	// Upload, when set, gates every chunk this node serves (group limit on
	// the sender, optional voluntary cap on receivers).
	Upload         grouptransfer.Scheduler
	MaxOutstanding int // requests in flight per link (default 8)
	MaxStrikes     int // bad chunks before a link is dropped (default 3)

	OnComplete func()
	OnLinkDown func(linkID, peer string, err error)
	OnBadChunk func(peer string, chunk int)
	// Tamper is a test hook that alters chunks this node serves.
	Tamper func(chunk int, data []byte) []byte
}

// NodeStats are a node's counters.
type NodeStats struct {
	Have      int
	DownBytes int64
	UpBytes   int64
	BadChunks int64
	Links     int
	UpByPeer  map[string]int64
}

// Node runs the chunk exchange on all of a participant's links.
type Node struct {
	cfg NodeConfig
	ctx context.Context

	mu       sync.Mutex
	links    map[string]*link
	avail    []int         // how many connected neighbours have each chunk
	inflight map[int]*link // chunk -> link it was requested from
	upByPeer map[string]int64
	weights  map[string]int
	complete bool

	down, up, bad atomic.Int64
}

type link struct {
	a        LinkAssignment
	sc       *secureConn
	has      bitset
	out      int // outstanding requests
	strikes  int
	uploads  chan int
	ready    bool
	closed   chan struct{}
	closeOne sync.Once
}

// NewNode creates a node; links are added with AddLink.
func NewNode(ctx context.Context, cfg NodeConfig) *Node {
	if cfg.MaxOutstanding <= 0 {
		cfg.MaxOutstanding = 8
	}
	if cfg.MaxStrikes <= 0 {
		cfg.MaxStrikes = 3
	}
	n := &Node{
		cfg:      cfg,
		ctx:      ctx,
		links:    map[string]*link{},
		avail:    make([]int, cfg.Manifest.Chunks()),
		inflight: map[int]*link{},
		upByPeer: map[string]int64{},
		weights:  map[string]int{},
	}
	n.complete = cfg.Store.Count() == cfg.Manifest.Chunks()
	if cfg.Upload != nil {
		go func() { <-ctx.Done(); cfg.Upload.Close() }()
	}
	return n
}

// Complete reports whether every chunk is stored.
func (n *Node) Complete() bool {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.complete
}

// Stats returns counters.
func (n *Node) Stats() NodeStats {
	n.mu.Lock()
	links := len(n.links)
	up := make(map[string]int64, len(n.upByPeer))
	for k, v := range n.upByPeer {
		up[k] = v
	}
	n.mu.Unlock()
	return NodeStats{
		Have: n.cfg.Store.Count(), DownBytes: n.down.Load(), UpBytes: n.up.Load(),
		BadChunks: n.bad.Load(), Links: links, UpByPeer: up,
	}
}

// AddLink joins the link's relay room and starts exchanging chunks once
// the other end is there. It returns immediately.
func (n *Node) AddLink(a LinkAssignment) {
	l := &link{a: a, has: newBitset(n.cfg.Manifest.Chunks()), uploads: make(chan int, 4*n.cfg.MaxOutstanding+8), closed: make(chan struct{})}
	n.mu.Lock()
	if old, ok := n.links[a.ID]; ok {
		n.mu.Unlock()
		old.close()
		n.mu.Lock()
	}
	n.links[a.ID] = l
	w := treeWeight
	if a.Backup {
		w = backupWeight
	}
	w = max(w, n.weights[a.Peer])
	n.weights[a.Peer] = w
	n.mu.Unlock()
	if n.cfg.Upload != nil {
		n.cfg.Upload.Register(a.Peer, w)
	}
	go n.runLink(l)
}

// DropLink closes a link.
func (n *Node) DropLink(id string) {
	n.mu.Lock()
	l := n.links[id]
	n.mu.Unlock()
	if l != nil {
		l.close()
	}
}

// Close drops every link.
func (n *Node) Close() {
	n.mu.Lock()
	var ls []*link
	for _, l := range n.links {
		ls = append(ls, l)
	}
	n.mu.Unlock()
	for _, l := range ls {
		l.close()
	}
}

func (l *link) close() {
	l.closeOne.Do(func() { close(l.closed) })
}

func u32(b []byte) (int, error) {
	if len(b) < 4 {
		return 0, errors.New("short message")
	}
	return int(binary.BigEndian.Uint32(b)), nil
}

func frame(t byte, idx int, data []byte) []byte {
	out := make([]byte, 5+len(data))
	out[0] = t
	binary.BigEndian.PutUint32(out[1:5], uint32(idx))
	copy(out[5:], data)
	return out
}

func (n *Node) runLink(l *link) {
	err := n.linkSession(l)
	l.close()
	n.mu.Lock()
	if cur, ok := n.links[l.a.ID]; ok && cur == l {
		delete(n.links, l.a.ID)
	}
	// Forget what this neighbour had and re-request its chunks elsewhere.
	if l.ready {
		for i := range n.avail {
			if l.has.get(i) {
				n.avail[i]--
			}
		}
	}
	for i, from := range n.inflight {
		if from == l {
			delete(n.inflight, i)
		}
	}
	others := n.linkListLocked()
	stillLinked := false
	for _, o := range others {
		if o.a.Peer == l.a.Peer {
			stillLinked = true
		}
	}
	if !stillLinked {
		delete(n.weights, l.a.Peer)
	}
	n.mu.Unlock()
	if n.cfg.Upload != nil && !stillLinked {
		n.cfg.Upload.Unregister(l.a.Peer)
	}
	for _, o := range others {
		n.fill(o)
	}
	if n.cfg.OnLinkDown != nil && n.ctx.Err() == nil {
		n.cfg.OnLinkDown(l.a.ID, l.a.Peer, err)
	}
}

func (n *Node) linkListLocked() []*link {
	out := make([]*link, 0, len(n.links))
	for _, l := range n.links {
		out = append(out, l)
	}
	return out
}

func (n *Node) linkSession(l *link) error {
	ctx, cancel := context.WithCancel(n.ctx)
	defer cancel()
	go func() {
		select {
		case <-l.closed:
			cancel()
		case <-ctx.Done():
		}
	}()
	c, err := joinRoom(ctx, n.cfg.Relay, n.cfg.RelayPassword, l.a.Room)
	if err != nil {
		return fmt.Errorf("join link room: %w", err)
	}
	sendDir, recvDir := byte(dirChildToParent), byte(dirParentToChild)
	if l.a.Parent {
		sendDir, recvDir = dirParentToChild, dirChildToParent
	}
	sc, err := newSecureConn(c, l.a.Key, sendDir, recvDir)
	if err != nil {
		c.Close()
		return err
	}
	n.mu.Lock()
	l.sc = sc
	n.mu.Unlock()
	stop := context.AfterFunc(ctx, sc.Close)
	defer stop()

	// Both ends prove they hold the link key and name themselves.
	if err = sc.Send(append([]byte{msgHello}, n.cfg.ID...)); err != nil {
		return err
	}
	hello, err := sc.Recv()
	if err != nil {
		return fmt.Errorf("link handshake: %w", err)
	}
	if len(hello) < 1 || hello[0] != msgHello || string(hello[1:]) != l.a.Peer {
		return errors.New("link handshake: unexpected peer")
	}
	if err = sc.Send(append([]byte{msgBitfield}, n.cfg.Store.Bitfield()...)); err != nil {
		return err
	}
	go n.uploader(ctx, l)

	for {
		msg, err := sc.Recv()
		if err != nil {
			return err
		}
		if len(msg) == 0 {
			continue
		}
		switch msg[0] {
		case msgBitfield:
			bits := bitsetFrom(msg[1:], n.cfg.Manifest.Chunks())
			n.mu.Lock()
			if !l.ready {
				l.has = bits
				for i := range n.avail {
					if bits.get(i) {
						n.avail[i]++
					}
				}
				l.ready = true
			}
			n.mu.Unlock()
			n.fill(l)
		case msgHave:
			i, err := u32(msg[1:])
			if err != nil || i >= n.cfg.Manifest.Chunks() {
				return errors.New("bad HAVE")
			}
			n.mu.Lock()
			if l.ready && !l.has.get(i) {
				l.has.set(i)
				n.avail[i]++
			}
			n.mu.Unlock()
			n.fill(l)
		case msgRequest:
			i, err := u32(msg[1:])
			if err != nil || i >= n.cfg.Manifest.Chunks() {
				return errors.New("bad REQUEST")
			}
			select {
			case l.uploads <- i:
			default:
				return errors.New("peer exceeded its request window")
			}
		case msgReject:
			i, _ := u32(msg[1:])
			n.mu.Lock()
			if n.inflight[i] == l {
				delete(n.inflight, i)
				l.out--
			}
			n.mu.Unlock()
			n.fill(l)
		case msgPiece:
			i, err := u32(msg[1:])
			if err != nil {
				return err
			}
			if drop, err := n.onPiece(l, i, msg[5:]); err != nil {
				return err
			} else if drop {
				return fmt.Errorf("dropped after %d bad chunks", l.strikes)
			}
		}
	}
}

// uploader serves this link's requests one at a time.
func (n *Node) uploader(ctx context.Context, l *link) {
	for {
		select {
		case <-ctx.Done():
			return
		case i := <-l.uploads:
			if !n.cfg.Store.Has(i) {
				_ = l.sc.Send(frame(msgReject, i, nil))
				continue
			}
			data, err := n.cfg.Store.Read(i)
			if err != nil {
				_ = l.sc.Send(frame(msgReject, i, nil))
				continue
			}
			if n.cfg.Upload != nil {
				if err := n.cfg.Upload.Acquire(ctx, l.a.Peer, len(data)); err != nil {
					return
				}
			}
			if n.cfg.Tamper != nil {
				data = n.cfg.Tamper(i, data)
			}
			if err := l.sc.Send(frame(msgPiece, i, data)); err != nil {
				return
			}
			n.up.Add(int64(len(data)))
			n.mu.Lock()
			n.upByPeer[l.a.Peer] += int64(len(data))
			n.mu.Unlock()
		}
	}
}

// onPiece verifies and stores a chunk. drop reports a link to cut.
func (n *Node) onPiece(l *link, i int, data []byte) (drop bool, err error) {
	n.mu.Lock()
	if n.inflight[i] == l {
		delete(n.inflight, i)
		l.out--
	}
	already := n.cfg.Store.Has(i)
	n.mu.Unlock()
	if already {
		n.fill(l)
		return false, nil
	}
	if !n.cfg.Manifest.Verify(i, data) {
		n.bad.Add(1)
		n.mu.Lock()
		l.strikes++
		strikes := l.strikes
		n.mu.Unlock()
		if n.cfg.OnBadChunk != nil {
			n.cfg.OnBadChunk(l.a.Peer, i)
		}
		if strikes >= n.cfg.MaxStrikes {
			return true, nil
		}
		n.fill(l)
		return false, nil
	}
	if err := n.cfg.Store.Write(i, data); err != nil {
		return false, err
	}
	n.down.Add(int64(len(data)))
	have := frame(msgHave, i, nil)
	n.mu.Lock()
	links := n.linkListLocked()
	done := !n.complete && n.cfg.Store.Count() == n.cfg.Manifest.Chunks()
	if done {
		n.complete = true
	}
	n.mu.Unlock()
	for _, o := range links {
		if sc := n.connOf(o); sc != nil {
			_ = sc.Send(have)
		}
	}
	if done && n.cfg.OnComplete != nil {
		n.cfg.OnComplete()
	}
	n.fill(l)
	return false, nil
}

// fill keeps up to MaxOutstanding requests in flight on l, choosing the
// rarest chunk among neighbours and, on ties, the lowest index (so a tree
// streams the file in order and pipelines down its levels).
func (n *Node) fill(l *link) {
	var reqs []int
	n.mu.Lock()
	sc := l.sc
	if !l.ready || sc == nil {
		n.mu.Unlock()
		return
	}
	limit := n.cfg.MaxOutstanding
	backup := l.a.Backup && !l.a.Parent
	if backup {
		limit = max(2, limit/2)
	}
	for l.out < limit {
		if backup {
			// Fill from the end; the tree streams from the start.
			best := -1
			for i := len(n.avail) - 1; i >= 0; i-- {
				if l.has.get(i) && n.inflight[i] == nil && !n.cfg.Store.Has(i) {
					best = i
					break
				}
			}
			if best < 0 {
				break
			}
			n.inflight[best] = l
			l.out++
			reqs = append(reqs, best)
			continue
		}
		best, bestAvail := -1, 0
		for i := range n.avail {
			if !l.has.get(i) || n.inflight[i] != nil || n.cfg.Store.Has(i) {
				continue
			}
			if best < 0 || n.avail[i] < bestAvail {
				best, bestAvail = i, n.avail[i]
				if bestAvail <= 1 {
					break
				}
			}
		}
		if best < 0 {
			break
		}
		n.inflight[best] = l
		l.out++
		reqs = append(reqs, best)
	}
	n.mu.Unlock()
	for _, i := range reqs {
		if err := sc.Send(frame(msgRequest, i, nil)); err != nil {
			l.close()
			return
		}
	}
}

func (n *Node) connOf(l *link) *secureConn {
	n.mu.Lock()
	defer n.mu.Unlock()
	return l.sc
}
