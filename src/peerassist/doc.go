// Package peerassist implements model 2 of the group transfer study:
// peer-assisted distribution. The sender is a tracker and the first seed;
// receivers forward verified chunks to each other, so the sender uploads
// roughly (children of the sender) copies of the payload instead of N.
//
// Design (see docs/peer-assisted.md):
//
//   - Control plane: every receiver has its own code and PAKE handshake with
//     the sender (purpose "peer-assist"). Over that channel the sender sends
//     the manifest (file list + SHA-256 of every chunk) and link assignments.
//   - Link plane: the tracker places receivers in a tree (fan-out k; k=1 is a
//     chain; star = every receiver under the sender). For each tree edge it
//     creates a link: a random relay room and a random 32-byte key, delivered
//     to both ends over their own PAKE channels. Receivers therefore never
//     need to reach each other directly (no NAT traversal): every link goes
//     through the croc relay, and no key is shared by the whole group.
//   - Data: a small BitTorrent-like protocol on every link (BITFIELD, HAVE,
//     REQUEST, PIECE). Each received chunk is checked against the manifest
//     before it is stored or forwarded, so a faulty or malicious forwarder
//     cannot corrupt anyone's file. Chunks are forwarded as soon as they are
//     verified, which pipelines the tree.
//   - Faults: when a receiver drops, the tracker re-attaches its children to
//     another node outside their own subtree (or to the sender). Receivers
//     keep a resume file, so a restarted receiver continues where it stopped.
package peerassist
