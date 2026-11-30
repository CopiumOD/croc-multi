package cli

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/schollz/croc/v11/internal/cli"
	"github.com/schollz/croc/v11/src/croc"
	"github.com/schollz/croc/v11/src/grouptransfer"
	"github.com/schollz/croc/v11/src/models"
	"github.com/schollz/croc/v11/src/peerassist"
	"github.com/schollz/croc/v11/src/utils"
)

// peerAssistFlags are the extra "croc group" flags for model 2.
func peerAssistFlags() []cli.Flag {
	return []cli.Flag{
		&cli.BoolFlag{Name: "peer-assist", Usage: "model 2: receivers forward verified chunks to each other (receivers run \"croc join <code>\")"},
		&cli.StringFlag{Name: "topology", Value: "tree", Usage: "peer-assist layout: tree, chain, star or hybrid (tree + a direct link to the sender for everyone)"},
		&cli.IntFlag{Name: "fanout", Value: 2, Usage: "peer-assist: children per receiver in a tree"},
		&cli.IntFlag{Name: "seed-fanout", Usage: "peer-assist: receivers fed directly by the sender (default --fanout)"},
		&cli.StringFlag{Name: "chunk-size", Value: "256K", Usage: "peer-assist: chunk size, each chunk is hashed and checked"},
	}
}

type peerAssistArgs struct {
	ids     []string
	waitFor int
	startAt time.Time
	limit   int64
	policy  grouptransfer.Policy
	base    croc.Options
	newCode func() (string, error)
	files   []croc.FileInfo
}

func peerAssistSend(c *cli.Context, a peerAssistArgs) error {
	chunk, err := grouptransfer.ParseRate(c.String("chunk-size"))
	if err != nil || chunk < 4<<10 || chunk > 16<<20 {
		return errors.New("--chunk-size must be between 4K and 16M")
	}
	if len(a.files) == 0 {
		return errors.New("peer-assist needs at least one file (empty folders only are not supported)")
	}
	out := os.Stdout
	var printMu sync.Mutex
	printf := func(format string, args ...any) {
		printMu.Lock()
		fmt.Fprintf(out, format, args...)
		printMu.Unlock()
	}
	cfg := peerassist.Config{
		Relay:         a.base.RelayAddress,
		RelayPassword: a.base.RelayPassword,
		Curve:         a.base.Curve,
		Topology:      c.String("topology"),
		Fanout:        c.Int("fanout"),
		SeedFanout:    c.Int("seed-fanout"),
		ChunkSize:     int(chunk),
		SeedRate:      a.limit,
		Policy:        a.policy,
		MaxReceivers:  c.Int("max-receivers"),
		MaxRetries:    retriesFlag(c.Int("retries")),
		JoinTimeout:   c.Duration("join-timeout"),
		WaitFor:       a.waitFor,
		StartAt:       a.startAt,
		NewCode:       a.newCode,
		OnStart: func(ready int, reason string) {
			printf("[%s] START: %d receiver(s) connected (%s)\n", time.Now().Format("15:04:05"), ready, reason)
		},
		OnEvent: func(e grouptransfer.Event) {
			line := fmt.Sprintf("[%s] %s: %s -> %s", e.Time.Format("15:04:05"), e.PeerID, e.From, e.To)
			if e.Err != nil {
				line += " (" + e.Err.Error() + ")"
			}
			printf("%s\n", line)
		},
		OnTopology: func(parent, child string) {
			printf("[%s] tree: %s -> %s\n", time.Now().Format("15:04:05"), parent, child)
		},
	}
	if cfg.Relay == "" {
		return errors.New("peer-assist needs an IPv4/hostname relay (--relay)")
	}
	tr, err := peerassist.NewTracker(cfg, a.files)
	if err != nil {
		return err
	}
	m := tr.Manifest()

	flags := ""
	if !a.base.PublicRelay && a.base.RelayAddress != models.DEFAULT_RELAY {
		flags += "--relay " + groupShellQuote(a.base.RelayAddress) + " "
	}
	if a.base.RelayPassword != models.DEFAULT_PASSPHRASE {
		flags += "--pass " + groupShellQuote(a.base.RelayPassword) + " "
	}
	if a.base.Curve != "" && a.base.Curve != "p256" {
		flags += "--curve " + groupShellQuote(a.base.Curve) + " "
	}
	printf("Peer-assisted group transfer: %d file(s), %s in %d chunks of %s, %d receiver(s), topology %s",
		len(m.Files), humanSize(m.Total), m.Chunks(), humanSize(int64(m.ChunkSize)), len(a.ids), cfg.Topology)
	if cfg.Topology == "tree" || cfg.Topology == "hybrid" {
		printf(" (fan-out %d)", cfg.Fanout)
	}
	printf(", sender limit %s\n", limitLabel(a.limit))
	switch {
	case a.waitFor > 0 && !a.startAt.IsZero():
		printf("Data starts when %d receiver(s) are connected, or at %s, whichever comes first.\n", a.waitFor, a.startAt.Format("15:04:05 02/01"))
	case a.waitFor > 0:
		printf("Data starts when %d receiver(s) are connected.\n", a.waitFor)
	case !a.startAt.IsZero():
		printf("Data starts at %s (in %s). Receivers can join before that.\n", a.startAt.Format("15:04:05 02/01"), time.Until(a.startAt).Round(time.Second))
	}
	if !a.startAt.IsZero() && time.Until(a.startAt) > 2*time.Hour {
		printf("Warning: receivers that join more than ~3h before the start may be disconnected by the relay's idle timeout.\n")
	}
	printf("Receivers stay online after they finish, to forward to others, until the whole group is done.\n")
	printf("Give each receiver their own command:\n")
	for _, id := range a.ids {
		code, errAdd := tr.AddPeer(id)
		if errAdd != nil {
			return errAdd
		}
		printf("  %-10s croc %sjoin %s\n", id, flags, code)
	}
	printf("\n")

	if err = tr.Start(c.Context); err != nil {
		return err
	}
	done := make(chan struct{})
	go func() {
		ticker := time.NewTicker(max(c.Duration("interval"), 200*time.Millisecond))
		defer ticker.Stop()
		for {
			select {
			case <-done:
				return
			case <-ticker.C:
				printf("%s", peerAssistProgress(tr.Report()))
			}
		}
	}()
	rep, runErr := tr.Wait()
	close(done)
	printf("\n%s", peerAssistTable(rep))
	if path := c.String("report"); path != "" {
		if errReport := writePeerAssistReport(path, rep, cfg); errReport != nil {
			printf("could not write report: %v\n", errReport)
		} else {
			printf("report written to %s\n", path)
		}
	}
	return runErr
}

func pct(have, total int) float64 {
	if total == 0 {
		return 100
	}
	return 100 * float64(have) / float64(total)
}

func peerAssistProgress(r peerassist.Report) string {
	var b strings.Builder
	fmt.Fprintf(&b, "[%s] sender up %s |", time.Now().Format("15:04:05"), humanSize(r.SeedUpBytes))
	for _, p := range r.Peers {
		fmt.Fprintf(&b, " %s %.0f%%", p.ID, pct(p.Have, r.Chunks))
		if p.Parent != "" && !p.State.Terminal() {
			fmt.Fprintf(&b, "<%s", p.Parent)
		}
	}
	b.WriteString("\n")
	return b.String()
}

func peerAssistTable(r peerassist.Report) string {
	var b strings.Builder
	fmt.Fprintf(&b, "%-10s %-12s %-8s %5s %10s %10s %5s %9s %s\n", "RECEIVER", "STATE", "PARENT", "DEPTH", "RECEIVED", "FORWARDED", "BAD", "TIME", "ERROR")
	peers := append([]peerassist.PeerReport(nil), r.Peers...)
	sort.SliceStable(peers, func(i, j int) bool { return peers[i].Depth < peers[j].Depth })
	for _, p := range peers {
		dur := ""
		if !p.CompletedAt.IsZero() && !r.StartedAt.IsZero() {
			dur = p.CompletedAt.Sub(r.StartedAt).Round(10 * time.Millisecond).String()
		}
		errText := ""
		if p.Err != nil {
			errText = p.Err.Error()
		}
		fmt.Fprintf(&b, "%-10s %-12s %-8s %5d %10s %10s %5d %9s %s\n", p.ID, p.State, p.Parent, p.Depth,
			humanSize(p.Down), humanSize(p.Up), p.Bad, dur, errText)
	}
	n := int64(len(r.Peers))
	fmt.Fprintf(&b, "\nSender uploaded %s for %d receiver(s) x %s = %.2f copies (star would be %d copies); offload %.0f%%\n",
		humanSize(r.SeedUpBytes), n, humanSize(r.PayloadBytes), float64(r.SeedUpBytes)/float64(max(r.PayloadBytes, 1)), n, 100*r.SeedOffload())
	fmt.Fprintf(&b, "Completed %d, failed %d, re-parented %d time(s), elapsed %s\n", r.Completed, r.Failed, r.Reparents, r.Elapsed.Round(10*time.Millisecond))
	return b.String()
}

type peerAssistReportPeer struct {
	ID             string  `json:"id"`
	State          string  `json:"state"`
	Parent         string  `json:"parent"`
	Depth          int     `json:"depth"`
	ReceivedBytes  int64   `json:"received_bytes"`
	ForwardedBytes int64   `json:"forwarded_bytes"`
	BadChunks      int64   `json:"bad_chunks"`
	Attempts       int     `json:"attempts"`
	JoinedAt       string  `json:"joined_at,omitempty"`
	CompletedAt    string  `json:"completed_at,omitempty"`
	Seconds        float64 `json:"seconds_from_start,omitempty"`
	Error          string  `json:"error,omitempty"`
}

type peerAssistReport struct {
	Model          string                 `json:"model"`
	Topology       string                 `json:"topology"`
	Fanout         int                    `json:"fanout"`
	ChunkSize      int                    `json:"chunk_size"`
	Chunks         int                    `json:"chunks"`
	PayloadBytes   int64                  `json:"payload_bytes"`
	SenderUpBytes  int64                  `json:"sender_up_bytes"`
	SenderCopies   float64                `json:"sender_copies"`
	SeedOffload    float64                `json:"seed_offload"`
	SenderUpByPeer map[string]int64       `json:"sender_up_by_peer"`
	LimitBytesPerS int64                  `json:"limit_bytes_per_s"`
	StartedAt      string                 `json:"started_at,omitempty"`
	StartReason    string                 `json:"start_reason,omitempty"`
	ElapsedSeconds float64                `json:"elapsed_seconds"`
	Completed      int                    `json:"completed"`
	Failed         int                    `json:"failed"`
	Reparents      int                    `json:"reparents"`
	Peers          []peerAssistReportPeer `json:"peers"`
}

func writePeerAssistReport(path string, r peerassist.Report, cfg peerassist.Config) error {
	ts := func(t time.Time) string {
		if t.IsZero() {
			return ""
		}
		return t.Format(time.RFC3339Nano)
	}
	out := peerAssistReport{
		Model: "peer-assist", Topology: cfg.Topology, Fanout: cfg.Fanout, ChunkSize: cfg.ChunkSize,
		Chunks: r.Chunks, PayloadBytes: r.PayloadBytes, SenderUpBytes: r.SeedUpBytes,
		SenderCopies: float64(r.SeedUpBytes) / float64(max(r.PayloadBytes, 1)), SeedOffload: r.SeedOffload(),
		SenderUpByPeer: r.SeedUpByPeer, LimitBytesPerS: cfg.SeedRate, StartedAt: ts(r.StartedAt), StartReason: r.StartReason,
		ElapsedSeconds: r.Elapsed.Seconds(), Completed: r.Completed, Failed: r.Failed, Reparents: r.Reparents,
	}
	for _, p := range r.Peers {
		rp := peerAssistReportPeer{
			ID: p.ID, State: p.State.String(), Parent: p.Parent, Depth: p.Depth, ReceivedBytes: p.Down,
			ForwardedBytes: p.Up, BadChunks: p.Bad, Attempts: p.Attempts, JoinedAt: ts(p.JoinedAt), CompletedAt: ts(p.CompletedAt),
		}
		if !p.CompletedAt.IsZero() && !r.StartedAt.IsZero() {
			rp.Seconds = p.CompletedAt.Sub(r.StartedAt).Seconds()
		}
		if p.Err != nil {
			rp.Error = p.Err.Error()
		}
		out.Peers = append(out.Peers, rp)
	}
	data, err := json.MarshalIndent(out, "", "  ")
	if err != nil {
		return err
	}
	return os.WriteFile(path, append(data, '\n'), 0o644)
}

// ---------------------------------------------------------------- join

func joinCommand() *cli.Command {
	return &cli.Command{
		Name:      "join",
		Usage:     "receive a peer-assisted group transfer (croc group --peer-assist) and help forward it",
		ArgsUsage: "[code]",
		HelpName:  "croc join",
		Description: `Joins a peer-assisted group with the code the sender gave you. Every chunk is
checked against the sender's hash list, then forwarded to the receivers below
you. Keep it running until it says the whole group is done.
The code can also be given in CROC_SECRET, or typed at the prompt.`,
		Flags: []cli.Flag{
			&cli.StringFlag{Name: "out", Value: ".", Usage: "folder to write the files into"},
			&cli.BoolFlag{Name: "overwrite", Usage: "replace existing files of a different size"},
			&cli.StringFlag{Name: "upload-limit", Usage: "cap what you forward to other receivers, e.g. 5M (bytes/s)"},
			&cli.DurationFlag{Name: "interval", Value: 2 * time.Second, Usage: "how often to print progress"},
			&cli.BoolFlag{Name: "demo-corrupt", Hidden: true, Usage: "demo only: flip one byte in every chunk this receiver forwards, to show that the others reject it"},
		},
		Action: joinReceive,
	}
}

func joinReceive(c *cli.Context) error {
	setDebugLevel(c)
	code := strings.TrimSpace(c.Args().First())
	if code == "" {
		code = strings.TrimSpace(os.Getenv("CROC_SECRET"))
	}
	if code == "" {
		var err error
		if code, err = utils.GetInputContext(c.Context, "Enter group code: "); err != nil {
			return err
		}
		code = strings.TrimSpace(code)
	}
	upLimit, err := grouptransfer.ParseRate(c.String("upload-limit"))
	if err != nil {
		return err
	}
	opts := croc.Options{RelayAddress: c.String("relay"), RelayAddress6: c.String("relay6"), SharedSecret: code}
	if usesPublicRelay(c, opts) {
		if err := assignPublicRelayForCode(&opts); err != nil {
			return fmt.Errorf("could not select public relay: %w", err)
		}
	}
	interval := max(c.Duration("interval"), 200*time.Millisecond)
	var lastPrint time.Time
	var printMu sync.Mutex
	res, err := peerassist.Join(c.Context, peerassist.JoinConfig{
		Code: code, Relay: opts.RelayAddress, RelayPassword: determinePass(c), Curve: c.String("curve"),
		OutDir: c.String("out"), Overwrite: c.Bool("overwrite"), UploadLimit: upLimit,
		Tamper: demoCorrupt(c.Bool("demo-corrupt")),
		OnManifest: func(m *peerassist.Manifest, id string, resumed int) {
			fmt.Printf("Joined as %s: %d file(s), %s in %d chunks", id, len(m.Files), humanSize(m.Total), m.Chunks())
			if resumed > 0 {
				fmt.Printf(" (%d already on disk, resuming)", resumed)
			}
			fmt.Println()
			for i, f := range m.Files {
				if i == 5 {
					fmt.Printf("  ... and %d more\n", len(m.Files)-5)
					break
				}
				fmt.Printf("  %s (%s)\n", f.Path, humanSize(f.Size))
			}
			fmt.Println("Waiting for the sender to start...")
		},
		OnLink: func(event, peer string, parent bool, linkErr error) {
			role := "child"
			if parent {
				role = "parent"
			}
			suffix := ""
			if linkErr != nil {
				suffix = " (" + linkErr.Error() + ")"
			}
			fmt.Printf("[%s] link %s: %s %s%s\n", time.Now().Format("15:04:05"), event, role, peer, suffix)
		},
		OnStatus: func(s peerassist.JoinStatus) {
			printMu.Lock()
			defer printMu.Unlock()
			if time.Since(lastPrint) < interval && !s.Complete {
				return
			}
			lastPrint = time.Now()
			state := "receiving"
			if s.Complete {
				state = "complete, forwarding"
			}
			fmt.Printf("[%s] %.0f%% (%d/%d chunks) %s, received %s, forwarded %s",
				time.Now().Format("15:04:05"), pct(s.Have, s.Chunks), s.Have, s.Chunks, state, humanSize(s.DownBytes), humanSize(s.UpBytes))
			if s.BadChunks > 0 {
				fmt.Printf(", rejected %d bad chunk(s)", s.BadChunks)
			}
			fmt.Println()
		},
	})
	if err != nil {
		return err
	}
	fmt.Printf("Done: %s saved in %s. The whole group has finished.\n", humanSize(res.Manifest.Total), c.String("out"))
	return nil
}

// demoCorrupt backs the hidden "croc join --demo-corrupt" flag: this receiver
// flips one byte in every chunk it forwards, so a demo can show the others
// rejecting the chunk (SHA-256 mismatch), cutting the link after 3 bad chunks
// and moving to another parent. Its own copy stays correct.
func demoCorrupt(on bool) func(int, []byte) []byte {
	if !on {
		return nil
	}
	return func(_ int, data []byte) []byte {
		out := append([]byte(nil), data...)
		if len(out) > 0 {
			out[len(out)/2] ^= 0xff
		}
		return out
	}
}
