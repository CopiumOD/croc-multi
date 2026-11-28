package cli

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/schollz/croc/v11/internal/cli"
	"github.com/schollz/croc/v11/src/codephrase"
	"github.com/schollz/croc/v11/src/comm"
	"github.com/schollz/croc/v11/src/croc"
	"github.com/schollz/croc/v11/src/grouptransfer"
	"github.com/schollz/croc/v11/src/models"
	"github.com/schollz/croc/v11/src/publicrelay"
	"github.com/schollz/croc/v11/src/tcp"
)

func groupCommand() *cli.Command {
	return &cli.Command{
		Name:  "group",
		Usage: "send the same files to several receivers at once (one code per receiver)",
		Description: `Starts one independent croc session per receiver: each receiver gets its own
code, PAKE handshake, key and P2P/relay route. Receivers run plain "croc <code>".
A group scheduler shares one upload limit between all receivers.`,
		ArgsUsage: "[filename(s) or folder]",
		HelpName:  "croc group",
		Flags: []cli.Flag{
			&cli.IntFlag{Name: "receivers", Aliases: []string{"n"}, Value: 2, Usage: "number of receivers"},
			&cli.StringFlag{Name: "names", Usage: "comma separated receiver names (overrides --receivers)"},
			&cli.StringFlag{Name: "weights", Usage: "comma separated DRR weights, in receiver order (default 1 each)"},
			&cli.IntFlag{Name: "max-receivers", Value: 10, Usage: "upper bound on receivers in the group"},
			&cli.StringFlag{Name: "limit", Usage: "group upload limit shared by all receivers, e.g. 10M (bytes/s, 0 = unlimited)"},
			&cli.StringFlag{Name: "scheduler", Value: "drr", Usage: "bandwidth scheduler: drr, rr, equal, none"},
			&cli.IntFlag{Name: "quantum", Usage: "DRR quantum in bytes (0 = one 32 KiB chunk)"},
			&cli.StringFlag{Name: "cache", Value: "64M", Usage: "shared chunk cache size (0 disables the cache)"},
			&cli.BoolFlag{Name: "no-shared-source", Usage: "baseline: every session reads the file itself"},
			&cli.BoolFlag{Name: "no-shared-hash", Usage: "baseline: every session hashes the file itself"},
			&cli.IntFlag{Name: "retries", Value: 3, Usage: "new sessions a receiver gets after its session fails"},
			&cli.DurationFlag{Name: "join-timeout", Usage: "fail receivers that have not joined after this long (0 = wait)"},
			&cli.StringFlag{Name: "report", Usage: "write a JSON report of the run to this file"},
			&cli.DurationFlag{Name: "interval", Value: 2 * time.Second, Usage: "how often to print progress"},
			&cli.BoolFlag{Name: "allow-local", Usage: "also offer croc's local-network discovery (off by default: several senders on one machine confuse discovery)"},
			&cli.StringFlag{Name: "transport", Value: string(croc.TransportAuto), Usage: "sender file data transport (auto, derp, relay)"},
			&cli.StringFlag{Name: "hash", Value: "xxhash", Usage: "hash algorithm (xxhash, imohash, md5, highway)"},
			&cli.BoolFlag{Name: "zip", Usage: "zip folder before sending"},
			&cli.BoolFlag{Name: "git", Usage: "enable .gitignore respect / don't send ignored files"},
			&cli.BoolFlag{Name: "no-multi", Usage: "disable multiplexing"},
			&cli.IntFlag{Name: "port", Value: 9009, Usage: "base port for the relay"},
			&cli.IntFlag{Name: "transfers", Value: 4, Usage: "number of ports to use for transfers"},
			&cli.StringFlag{Name: "socks5", Value: "", Usage: "SOCKS5 proxy address", EnvVars: []string{"SOCKS5_PROXY"}},
			&cli.StringFlag{Name: "connect", Value: "", Usage: "add a http proxy", EnvVars: []string{"HTTP_PROXY"}},
		},
		Action: groupSend,
	}
}

// groupReceivers turns --receivers/--names/--weights into ids and weights.
func groupReceivers(count int, names, weights string) ([]string, []int, error) {
	var ids []string
	if strings.TrimSpace(names) != "" {
		seen := map[string]bool{}
		for n := range strings.SplitSeq(names, ",") {
			n = strings.TrimSpace(n)
			if n == "" {
				continue
			}
			if seen[n] {
				return nil, nil, fmt.Errorf("duplicate receiver name %q", n)
			}
			seen[n] = true
			ids = append(ids, n)
		}
	} else {
		if count < 1 {
			return nil, nil, errors.New("--receivers must be at least 1")
		}
		for i := 1; i <= count; i++ {
			ids = append(ids, "R"+strconv.Itoa(i))
		}
	}
	if len(ids) == 0 {
		return nil, nil, errors.New("no receivers")
	}
	ws := make([]int, len(ids))
	for i := range ws {
		ws[i] = 1
	}
	if strings.TrimSpace(weights) != "" {
		parts := strings.Split(weights, ",")
		if len(parts) != len(ids) {
			return nil, nil, fmt.Errorf("--weights has %d values for %d receivers", len(parts), len(ids))
		}
		for i, p := range parts {
			w, err := strconv.Atoi(strings.TrimSpace(p))
			if err != nil || w < 1 {
				return nil, nil, fmt.Errorf("invalid weight %q", p)
			}
			ws[i] = w
		}
	}
	return ids, ws, nil
}

func groupSend(c *cli.Context) (err error) {
	setDebugLevel(c)
	comm.Socks5Proxy = c.String("socks5")
	comm.HttpProxy = c.String("connect")
	fnames := c.Args().Slice()
	if len(fnames) == 0 {
		return errors.New("must specify file: croc group [filename(s) or folder]")
	}
	ids, weights, err := groupReceivers(c.Int("receivers"), c.String("names"), c.String("weights"))
	if err != nil {
		return err
	}
	if len(ids) > c.Int("max-receivers") {
		return fmt.Errorf("%d receivers exceed --max-receivers %d", len(ids), c.Int("max-receivers"))
	}
	limit, err := grouptransfer.ParseRate(c.String("limit"))
	if err != nil {
		return err
	}
	cacheBytes, err := grouptransfer.ParseRate(c.String("cache"))
	if err != nil {
		return fmt.Errorf("invalid --cache: %w", err)
	}
	policy, err := grouptransfer.ParsePolicy(c.String("scheduler"))
	if err != nil {
		return err
	}
	transport, err := croc.ParseTransportMode(c.String("transport"))
	if err != nil {
		return err
	}

	ports := make([]string, c.Int("transfers")+1)
	for i := range ports {
		ports[i] = strconv.Itoa(c.Int("port") + i)
	}
	base := croc.Options{
		IsSender:         true,
		Debug:            c.Bool("debug"),
		RelayAddress:     c.String("relay"),
		RelayAddress6:    c.String("relay6"),
		RelayPorts:       ports,
		RelayPassword:    determinePass(c),
		DisableLocal:     !c.Bool("allow-local"),
		NoMultiplexing:   c.Bool("no-multi"),
		NoCompress:       c.Bool("no-compress"),
		Curve:            c.String("curve"),
		HashAlgorithm:    c.String("hash"),
		ThrottleUpload:   c.String("throttleUpload"),
		ZipFolder:        c.Bool("zip"),
		GitIgnore:        c.Bool("git"),
		MulticastAddress: c.String("multicast"),
		NoUpdateCheck:    true,
		Transport:        transport,
	}
	if base.RelayAddress != models.DEFAULT_RELAY {
		base.RelayAddress6 = ""
	} else if base.RelayAddress6 != models.DEFAULT_RELAY6 {
		base.RelayAddress = ""
	}
	if _, err = resolveSendTransport(&base); err != nil {
		return err
	}

	newCode := codephrase.Generate
	if usesPublicRelay(c, base) {
		relayIndex, errSelect := selectPublicRelay(c.Context, tcp.MeasureServerLatencyContext)
		if errSelect != nil {
			return errSelect
		}
		if err = assignPublicRelay(&base, relayIndex); err != nil {
			return err
		}
		count := len(publicrelay.Relays())
		newCode = func() (string, error) { return codephrase.GenerateForRelay(relayIndex, count) }
	}

	files, emptyFolders, totalFolders, err := croc.GetFilesInfoContext(c.Context, fnames, base.ZipFolder, base.GitIgnore, nil)
	if err != nil {
		return err
	}

	out := os.Stdout
	var printMu sync.Mutex
	printf := func(format string, a ...any) {
		printMu.Lock()
		fmt.Fprintf(out, format, a...)
		printMu.Unlock()
	}
	m, err := grouptransfer.NewManager(grouptransfer.Config{
		Base:                 base,
		MaxReceivers:         c.Int("max-receivers"),
		GlobalRate:           limit,
		Policy:               policy,
		Quantum:              c.Int("quantum"),
		CacheBytes:           cacheBytes,
		DisableSharedSource:  c.Bool("no-shared-source"),
		DisableSharedPrepare: c.Bool("no-shared-hash"),
		MaxRetries:           retriesFlag(c.Int("retries")),
		JoinTimeout:          c.Duration("join-timeout"),
		NewCode:              newCode,
		OnEvent: func(e grouptransfer.Event) {
			line := fmt.Sprintf("[%s] %s: %s -> %s", e.Time.Format("15:04:05"), e.PeerID, e.From, e.To)
			if e.Err != nil {
				line += " (" + e.Err.Error() + ")"
			}
			printf("%s\n", line)
		},
	}, files, emptyFolders, totalFolders)
	if err != nil {
		return err
	}

	flags := ""
	if !base.PublicRelay && base.RelayAddress != models.DEFAULT_RELAY {
		flags += "--relay " + groupShellQuote(base.RelayAddress) + " "
	}
	if base.RelayPassword != models.DEFAULT_PASSPHRASE {
		flags += "--pass " + groupShellQuote(base.RelayPassword) + " "
	}
	printf("Group transfer: %d file(s), %s, %d receiver(s), scheduler %s, limit %s\n",
		len(files), humanSize(m.TotalSize()), len(ids), policy, limitLabel(limit))
	printf("Give each receiver their own command:\n")
	for i, id := range ids {
		p, errAdd := m.AddPeer(id, weights[i])
		if errAdd != nil {
			return errAdd
		}
		printf("  %-10s croc %s%s\n", id, flags, p.Code)
	}
	printf("\n")

	// Every session writes croc's own progress bars to stderr; with several
	// sessions they would interleave, so the group prints its own view.
	if !c.Bool("debug") {
		restore := silenceStderr()
		defer restore()
	}

	if err = m.Start(c.Context); err != nil {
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
				printf("%s", compactProgress(m.Progress()))
			}
		}
	}()
	prog, runErr := m.Wait()
	close(done)
	printf("\n%s", prog.Table())
	if path := c.String("report"); path != "" {
		if errReport := writeGroupReport(path, prog, limit); errReport != nil {
			printf("could not write report: %v\n", errReport)
		} else {
			printf("report written to %s\n", path)
		}
	}
	return runErr
}

func retriesFlag(n int) int {
	if n <= 0 {
		return -1 // the manager's "no retries"
	}
	return n
}

func limitLabel(limit int64) string {
	if limit <= 0 {
		return "unlimited"
	}
	return humanSize(limit) + "/s"
}

func humanSize(n int64) string {
	v := float64(n)
	units := []string{"B", "KiB", "MiB", "GiB", "TiB"}
	i := 0
	for v >= 1024 && i < len(units)-1 {
		v /= 1024
		i++
	}
	return fmt.Sprintf("%.1f %s", v, units[i])
}

func compactProgress(g grouptransfer.GroupProgress) string {
	var b strings.Builder
	for i, p := range g.Peers {
		if i > 0 {
			b.WriteString(" | ")
		}
		fmt.Fprintf(&b, "%s %s %.0f%%", p.ID, p.State, p.Percent())
	}
	return fmt.Sprintf("%s  (done %d/%d)\n", b.String(), g.Completed, len(g.Peers))
}

// silenceStderr points os.Stderr at the null device until restore runs.
func silenceStderr() (restore func()) {
	orig := os.Stderr
	devNull, err := os.OpenFile(os.DevNull, os.O_WRONLY, 0)
	if err != nil {
		return func() {}
	}
	os.Stderr = devNull
	return func() {
		os.Stderr = orig
		_ = devNull.Close()
	}
}

type groupReport struct {
	Policy          string                    `json:"policy"`
	LimitBytesPerS  int64                     `json:"limit_bytes_per_s"`
	TotalSize       int64                     `json:"payload_bytes"`
	SentBytes       int64                     `json:"sent_bytes"`
	ElapsedSeconds  float64                   `json:"elapsed_s"`
	Completed       int                       `json:"completed"`
	Failed          int                       `json:"failed"`
	JainFairness    float64                   `json:"jain_fairness"`
	PrepareComputes int64                     `json:"hash_computed"`
	PrepareHits     int64                     `json:"hash_reused"`
	Source          grouptransfer.SourceStats `json:"source"`
	Peers           []groupReportPeer         `json:"peers"`
}

type groupReportPeer struct {
	ID              string  `json:"id"`
	Weight          int     `json:"weight"`
	State           string  `json:"state"`
	Attempts        int     `json:"attempts"`
	SentBytes       int64   `json:"sent_bytes"`
	ThroughputBps   float64 `json:"throughput_bytes_per_s"`
	JoinedAt        string  `json:"joined_at,omitempty"`
	FirstByteAt     string  `json:"first_byte_at,omitempty"`
	CompletedAt     string  `json:"completed_at,omitempty"`
	GrantedBytes    int64   `json:"scheduler_granted_bytes"`
	SchedulerWaitMs float64 `json:"scheduler_wait_ms"`
	Error           string  `json:"error,omitempty"`
}

func writeGroupReport(path string, g grouptransfer.GroupProgress, limit int64) error {
	ts := func(t time.Time) string {
		if t.IsZero() {
			return ""
		}
		return t.Format(time.RFC3339Nano)
	}
	r := groupReport{
		Policy: string(g.Policy), LimitBytesPerS: limit, TotalSize: g.TotalSize, SentBytes: g.SentBytes,
		ElapsedSeconds: g.Elapsed.Seconds(), Completed: g.Completed, Failed: g.Failed,
		JainFairness: g.Fairness, PrepareComputes: g.PrepareComputes, PrepareHits: g.PrepareHits, Source: g.Source,
	}
	for _, p := range g.Peers {
		rp := groupReportPeer{
			ID: p.ID, Weight: p.Weight, State: p.State.String(), Attempts: p.Attempts, SentBytes: p.SentBytes,
			ThroughputBps: p.Throughput(), JoinedAt: ts(p.JoinedAt), FirstByteAt: ts(p.FirstByteAt),
			CompletedAt: ts(p.CompletedAt),
		}
		if s, ok := g.Sched[p.ID]; ok {
			rp.GrantedBytes = s.GrantedBytes
			rp.SchedulerWaitMs = float64(s.Wait.Microseconds()) / 1000
		}
		if p.Err != nil {
			rp.Error = p.Err.Error()
		}
		r.Peers = append(r.Peers, rp)
	}
	data, err := json.MarshalIndent(r, "", "  ")
	if err != nil {
		return err
	}
	return os.WriteFile(path, append(data, '\n'), 0o644)
}

// groupShellQuote mirrors croc's quoting of printed receive commands.
func groupShellQuote(s string) string {
	if s == "" {
		return "''"
	}
	for _, r := range s {
		if !(r >= 'a' && r <= 'z' || r >= 'A' && r <= 'Z' || r >= '0' && r <= '9' || strings.ContainsRune("@%+=:,./_-", r)) {
			return "'" + strings.ReplaceAll(s, "'", `'\''`) + "'"
		}
	}
	return s
}
