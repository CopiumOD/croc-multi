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
