// Package grouptransfer implements the Multi-Receiver Transfer Manager
// (MRTM): one sender delivers the same files to several receivers at once
// over a star topology.
//
// Every receiver gets its own croc session: its own code phrase, its own
// PAKE handshake and session key, its own P2P or relay route and its own
// reconnect logic. The manager adds what a single croc session lacks:
//
//   - Session Manager (manager.go, session.go, peer.go): creates one code
//     per receiver, tracks each receiver's state machine and isolates faults,
//     so a receiver that drops never cancels the others.
//   - Bandwidth Scheduler (scheduler.go, bandwidth.go): one group-wide
//     upload limit shared by all sessions, with Equal Share, Round Robin and
//     Deficit Round Robin policies for comparison.
//   - Shared preparation (manifest.go): each file is hashed once for the
//     whole group instead of once per receiver.
//   - Shared File Source (source.go): one reference-counted read handle per
//     file with an optional chunk cache and read statistics.
//   - Progress Monitor (progress.go): per-receiver progress, throughput and
//     Jain's fairness index.
//
// Receivers need no changes: each one runs plain `croc <code>`.
//
// Extension points for peer-assisted distribution (model 2) are kept
// narrow: the Scheduler interface, the Source interface and the per-peer
// state machine do not assume that the sender is the only uploader.
package grouptransfer
