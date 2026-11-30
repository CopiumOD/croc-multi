package cli

import (
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/schollz/croc/v11/src/grouptransfer"
)

func TestGroupReceivers(t *testing.T) {
	ids, ws, err := groupReceivers(3, "", "")
	if err != nil || len(ids) != 3 || ids[2] != "R3" || ws[0] != 1 {
		t.Fatalf("got %v %v %v", ids, ws, err)
	}
	ids, ws, err = groupReceivers(0, "An, Binh,Chi", "2,1,1")
	if err != nil || len(ids) != 3 || ids[1] != "Binh" || ws[0] != 2 {
		t.Fatalf("got %v %v %v", ids, ws, err)
	}
	for _, bad := range [][2]string{{"A,A", ""}, {"A,B", "1"}, {"A,B", "1,x"}, {"A", "0"}} {
		if _, _, err := groupReceivers(0, bad[0], bad[1]); err == nil {
			t.Fatalf("expected error for %v", bad)
		}
	}
	if _, _, err := groupReceivers(0, "", ""); err == nil {
		t.Fatal("zero receivers accepted")
	}
}

func TestWriteGroupReport(t *testing.T) {
	path := filepath.Join(t.TempDir(), "r.json")
	g := grouptransfer.GroupProgress{
		Policy:    grouptransfer.PolicyDRR,
		TotalSize: 100,
		Elapsed:   2 * time.Second,
		Fairness:  0.9,
		Peers: []grouptransfer.PeerSnapshot{{
			ID: "R1", Weight: 1, State: grouptransfer.Completed, SentBytes: 100,
			FirstByteAt: time.Unix(0, 0), LastByteAt: time.Unix(1, 0),
		}},
		Sched: map[string]grouptransfer.SchedStats{"R1": {GrantedBytes: 100, Wait: time.Millisecond}},
	}
	if err := writeGroupReport(path, g, 1<<20); err != nil {
		t.Fatal(err)
	}
	data, _ := os.ReadFile(path)
	var r groupReport
	if err := json.Unmarshal(data, &r); err != nil {
		t.Fatal(err)
	}
	if r.Policy != "drr" || len(r.Peers) != 1 || r.Peers[0].ThroughputBps != 100 || r.Peers[0].GrantedBytes != 100 {
		t.Fatalf("report %+v", r)
	}
}

func TestParseGroupStart(t *testing.T) {
	loc := time.FixedZone("ICT", 7*3600)
	now := time.Date(2026, 11, 26, 9, 30, 0, 0, loc)
	cases := []struct {
		after time.Duration
		at    string
		want  time.Time
	}{
		{0, "", time.Time{}},
		{10 * time.Second, "", now.Add(10 * time.Second)},
		{0, "10:00", time.Date(2026, 11, 26, 10, 0, 0, 0, loc)},
		{0, "10h", time.Date(2026, 11, 26, 10, 0, 0, 0, loc)},
		{0, "10:00:30", time.Date(2026, 11, 26, 10, 0, 30, 0, loc)},
		{0, "08:00", time.Date(2026, 11, 27, 8, 0, 0, 0, loc)}, // passed today -> tomorrow
		{0, "2026-11-27 10:00", time.Date(2026, 11, 27, 10, 0, 0, 0, loc)},
	}
	for _, c := range cases {
		got, err := parseGroupStart(c.after, c.at, now)
		if err != nil || !got.Equal(c.want) {
			t.Fatalf("parseGroupStart(%v, %q) = %v, %v; want %v", c.after, c.at, got, err, c.want)
		}
	}
	for _, bad := range []struct {
		after time.Duration
		at    string
	}{{time.Second, "10:00"}, {0, "tomorrow"}, {0, "2026-11-25 10:00"}, {-time.Second, ""}} {
		if _, err := parseGroupStart(bad.after, bad.at, now); err == nil {
			t.Fatalf("expected error for %v %q", bad.after, bad.at)
		}
	}
}

func TestDemoCorruptFlipsOneByteOfACopy(t *testing.T) {
	if demoCorrupt(false) != nil {
		t.Fatal("without --demo-corrupt no tamper hook may be installed")
	}
	in := []byte("0123456789")
	out := demoCorrupt(true)(3, in)
	if string(in) != "0123456789" {
		t.Fatalf("the hook must not change the stored chunk, got %q", in)
	}
	diff := 0
	for i := range in {
		if in[i] != out[i] {
			diff++
		}
	}
	if len(out) != len(in) || diff != 1 {
		t.Fatalf("want exactly one changed byte, got %d in %q", diff, out)
	}
}
