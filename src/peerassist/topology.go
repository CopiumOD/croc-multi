package peerassist

import "fmt"

// SenderID names the sender (the root and first seed) in the topology.
const SenderID = "sender"

// Topology modes.
const (
	TopologyTree  = "tree"  // every node forwards to up to Fanout children
	TopologyChain = "chain" // fan-out 1: S -> A -> B -> C
	TopologyStar  = "star"  // everyone under the sender (model 1 baseline)
	// TopologyHybrid is a tree in which every receiver also keeps a
	// direct link to the sender: chunks come from whichever source is
	// free (rarest first), so the sender's spare upload fills in when
	// receivers' uplinks are slow, and the tree carries the rest.
	TopologyHybrid = "hybrid"
)

// Topology is the distribution tree. It is not safe for concurrent use;
// the tracker guards it.
type Topology struct {
	Mode       string
	Fanout     int // children per receiver
	SeedFanout int // children of the sender; <= 0 = unlimited
	parent     map[string]string
	children   map[string][]string
	untrusted  map[string]bool
}

// NewTopology builds an empty tree. fanout <= 0 defaults to 2 for "tree";
// seedFanout <= 0 defaults to fanout (unlimited for "star").
func NewTopology(mode string, fanout, seedFanout int) (*Topology, error) {
	t := &Topology{Mode: mode, parent: map[string]string{}, children: map[string][]string{}, untrusted: map[string]bool{}}
	switch mode {
	case "", TopologyTree, TopologyHybrid:
		if mode == "" {
			t.Mode = TopologyTree
		}
		if fanout <= 0 {
			fanout = 2
		}
		if seedFanout <= 0 {
			seedFanout = fanout
		}
	case TopologyChain:
		fanout, seedFanout = 1, 1
	case TopologyStar:
		fanout, seedFanout = 0, 0
	default:
		return nil, fmt.Errorf("unknown topology %q (choose tree, chain, star, hybrid)", mode)
	}
	t.Fanout, t.SeedFanout = fanout, seedFanout
	return t, nil
}

func (t *Topology) capacity(id string) int {
	if id == SenderID {
		if t.SeedFanout <= 0 {
			return 1 << 30
		}
		return t.SeedFanout
	}
	if t.untrusted[id] {
		return 0
	}
	return t.Fanout
}

// Parent returns id's parent ("" when detached).
func (t *Topology) Parent(id string) string { return t.parent[id] }

// Children returns a copy of id's children.
func (t *Topology) Children(id string) []string {
	return append([]string(nil), t.children[id]...)
}

// Depth returns the number of hops from the sender (0 if detached).
func (t *Topology) Depth(id string) int {
	d := 0
	for cur := id; cur != SenderID; d++ {
		p, ok := t.parent[cur]
		if !ok || p == "" || d > len(t.parent) {
			return 0
		}
		cur = p
	}
	return d
}

func (t *Topology) inSubtree(root, id string) bool {
	if root == id {
		return true
	}
	for _, c := range t.children[root] {
		if t.inSubtree(c, id) {
			return true
		}
	}
	return false
}

// choose finds the shallowest node with free capacity that is not in
// avoid's subtree and not excluded; the sender when none qualifies.
func (t *Topology) choose(avoid string, exclude map[string]bool) string {
	queue := []string{SenderID}
	for len(queue) > 0 {
		cur := queue[0]
		queue = queue[1:]
		if avoid != "" && t.inSubtree(avoid, cur) {
			continue
		}
		if !exclude[cur] && len(t.children[cur]) < t.capacity(cur) {
			return cur
		}
		queue = append(queue, t.children[cur]...)
	}
	return SenderID
}

func (t *Topology) link(parent, child string) {
	t.parent[child] = parent
	t.children[parent] = append(t.children[parent], child)
}

func (t *Topology) unlink(child string) {
	p := t.parent[child]
	if p == "" {
		return
	}
	kids := t.children[p]
	for i, c := range kids {
		if c == child {
			t.children[p] = append(kids[:i:i], kids[i+1:]...)
			break
		}
	}
	t.parent[child] = ""
}

// Attach places a new node and returns its parent.
func (t *Topology) Attach(id string) string {
	t.unlink(id)
	p := t.choose(id, nil)
	t.link(p, id)
	return p
}

// Detach removes a node that went offline and returns its children, which
// are left without a parent (their own subtrees stay intact).
func (t *Topology) Detach(id string) []string {
	t.unlink(id)
	orphans := t.Children(id)
	for _, c := range orphans {
		t.parent[c] = ""
	}
	delete(t.children, id)
	delete(t.parent, id)
	return orphans
}

// Reattach gives a parentless node a new parent outside its own subtree,
// avoiding the nodes in exclude, and returns it.
func (t *Topology) Reattach(id string, exclude map[string]bool) string {
	t.unlink(id)
	p := t.choose(id, exclude)
	t.link(p, id)
	return p
}

// MarkUntrusted stops a node from receiving new children (it served bad
// chunks) and returns its current children so they can be moved.
func (t *Topology) MarkUntrusted(id string) []string {
	t.untrusted[id] = true
	return t.Children(id)
}
