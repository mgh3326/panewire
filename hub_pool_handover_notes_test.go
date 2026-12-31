package panewire

import (
	"encoding/json"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/mgh3326/panewire/internal/fleet"
)

func TestPoolHandoverJobNotes(t *testing.T) {
	const job = "sample"
	key := "handover-notes/" + job + "/sha256/" + digest("notes")
	saved := nodeJobNotesResult{Outcome: "saved", Key: key, Saved: 3, Left: 2, LeftBytes: 123, Largest: []jobNoteFile{{"data.png", 120}, {"a.bin", 3}}}
	for _, tc := range []struct {
		name  string
		reply map[string]any
		want  string
	}{
		{"saved", map[string]any{"result": saved}, "doc get " + key},
		{"snapshot", map[string]any{"result": saved}, "doc get " + key},
		{"old node", nil, ""},
		{"no answer", nil, "could not be saved"},
		{"error", map[string]any{"error": "invalid_args"}, "could not be saved"},
		{"invalid", map[string]any{"result": nodeJobNotesResult{Outcome: "none", Left: -1}}, "could not be saved"},
		{"missing size", map[string]any{"result": json.RawMessage(`{"outcome":"none","saved":0,"left":2,"left_bytes":100,"partial":false,"largest":[{"path":"data.bin"}]}`)}, "could not be saved"},
		{"null size", map[string]any{"result": json.RawMessage(`{"outcome":"none","saved":0,"left":2,"left_bytes":100,"partial":false,"largest":[{"path":"data.bin","size":null}]}`)}, "could not be saved"},
		{"alias", map[string]any{"result": json.RawMessage(`{"outcome":"none","saved":0,"left":0,"left_bytes":0,"partial":true,"Partial":false}`)}, "could not be saved"},
		{"duplicate", map[string]any{"result": json.RawMessage(`{"outcome":"none","saved":0,"left":0,"left_bytes":0,"partial":true,"partial":false}`)}, "could not be saved"},
		{"repeated path", map[string]any{"result": nodeJobNotesResult{Outcome: "none", Left: 2, LeftBytes: 100, Largest: []jobNoteFile{{"data.bin", 50}, {"data.bin", 50}}}}, "could not be saved"},
		{"wrong job", map[string]any{"result": nodeJobNotesResult{Outcome: "saved", Saved: 1, Key: strings.Replace(key, job, "another", 1)}}, "could not be saved"},
		{"refused", map[string]any{"result": nodeJobNotesResult{Outcome: "save_failed", Reason: "save_failed", Left: 2, LeftBytes: 123, Partial: true}}, "could not be saved"},
		{"empty", map[string]any{"result": nodeJobNotesResult{Outcome: "none"}}, "No eligible notes"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := handoverSnapshotFixture(t, job, 1, 3*time.Hour)
			f.hub.nodeCommandWait = 500 * time.Millisecond
			var replies []map[string]any
			if tc.name != "old node" {
				f.hub.mu.Lock()
				f.hub.nodes[spawnHolderHost(f.holder)].capabilities[hubCapabilityJobNotes] = true
				f.hub.mu.Unlock()
				replies = append(replies, tc.reply)
			}
			check := handoverReadReply(job)
			var snapshot map[string]any
			if tc.name == "snapshot" {
				check = map[string]any{"outcome": handoverDirty}
				snapshot = handoverSnapshotReply(job)
			}
			result := sweepHandoverSnapshot(t, f, window5h(), check, snapshot, replies...)
			if result.action != poolJobQueued || len(ownerLines(t, f.hub, "")) != 0 {
				t.Fatalf("sweep=%+v", result)
			}
			action := readOnlyPoolAction(t, f.hub)
			request := action.Data.Handover.Successor
			if _, err := fleet.ValidateSubmission(request); err != nil {
				t.Fatal(err)
			}
			_, paragraph, ok := strings.Cut(request.Brief, "\nThe old job folder")
			if !ok || !strings.Contains(paragraph, spawnHolderHost(f.holder)+":jobs/"+job+"/") || !strings.Contains(paragraph, tc.want) || len(paragraph) > 4096 {
				t.Fatal(request.Brief)
			}
			if tc.name == "saved" || tc.name == "snapshot" {
				for _, want := range []string{"read it first", "2 files (123 bytes)", "data.png (120 bytes)", "a.bin (3 bytes)", "another host"} {
					if !strings.Contains(paragraph, want) {
						t.Fatalf("missing %q in %s", want, paragraph)
					}
				}
			} else if strings.Contains(paragraph, "doc get") {
				t.Fatal(paragraph)
			}
			if tc.name == "refused" && (!strings.Contains(paragraph, "partial") || !strings.Contains(paragraph, "123 bytes")) {
				t.Fatal(paragraph)
			}
			if tc.name == "old node" && strings.Contains(paragraph, "Left behind") {
				t.Fatal(paragraph)
			}
			if snapshot == nil {
				assertHandoverSuccessor(t, request, job, job+"-q1")
			}
			action = closeHandover(t, f, action)
			guard := action.Data.Args.Handover
			if guard == nil || guard.Commit != request.Repository.Checkout.Sha || (guard.Snapshot != nil) != (snapshot != nil) {
				t.Fatalf("guard=%+v", guard)
			}
			if snapshot != nil && request.Repository.Checkout.Fetch != handoverSnapshotRef(job, handoverSnapCommit) {
				t.Fatal("missing fetch ref")
			}
		})
	}
}

func TestHandoverJobNotesMaximumParagraph(t *testing.T) {
	job := strings.Repeat("j", 128)
	notes := nodeJobNotesResult{Outcome: "saved", Saved: 40, Key: "handover-notes/" + job + "/sha256/" + digest("body"), Left: 19960, LeftBytes: 1 << 62, Partial: true}
	for i := range 10 {
		notes.Largest = append(notes.Largest, jobNoteFile{fmt.Sprintf("%d%s", i, strings.Repeat("x", 203)), 1 << 58})
	}
	if !validNodeJobNotesResult(notes) {
		t.Fatal("largest reply rejected")
	}
	paragraph := handoverJobParagraph(strings.Repeat("h", 128), job, &notes, 4<<10)
	if len(paragraph) > 4<<10 || !strings.Contains(paragraph, notes.Largest[9].Path) {
		t.Fatalf("%d bytes", len(paragraph))
	}
	request := quotaHolderRequest("implementer", "sample")
	request.Brief += paragraph
	if _, err := fleet.ValidateSubmission(request); err != nil {
		t.Fatal(err)
	}
	notes.Largest[0].Path += "123456789"
	if validNodeJobNotesResult(notes) {
		t.Fatal("oversize list accepted")
	}
}

func TestPoolHandoverJobNotesBriefBudget(t *testing.T) {
	const job = "sample"
	for _, space := range []int{1024, 220, 0} {
		t.Run(fmt.Sprintf("space-%d", space), func(t *testing.T) {
			f := handoverSnapshotFixture(t, job, 1, 3*time.Hour)
			host := spawnHolderHost(f.holder)
			f.hub.mu.Lock()
			f.hub.nodes[host].capabilities[hubCapabilityJobNotes] = true
			f.hub.mu.Unlock()
			exhaustion := window5h()
			check := handoverReadReply(job)
			var read nodeHandoverCheckResult
			if err := json.Unmarshal(mustJSON(check), &read); err != nil {
				t.Fatal(err)
			}
			base, err := handoverSuccessorRequest(f.holder.Request, job, job+"-q1", handoverExclude(exhaustion), host, exhaustion, read, nil)
			if err != nil {
				t.Fatal(err)
			}
			f.holder.Request.Brief += strings.Repeat("x", hubSpawnMaxBriefBytes-len(base.Brief)-space)
			key := "handover-notes/" + job + "/sha256/" + digest("notes")
			reply := nodeJobNotesResult{Outcome: "saved", Key: key, Saved: 1, Left: 2, LeftBytes: 123, Largest: []jobNoteFile{{strings.Repeat("a", 1024), 120}, {strings.Repeat("b", 1024), 3}}}
			result := sweepHandoverSnapshot(t, f, exhaustion, check, nil, map[string]any{"result": reply})
			if result.action != poolJobQueued || len(ownerLines(t, f.hub, "")) != 0 {
				t.Fatalf("sweep=%+v", result)
			}
			request := readOnlyPoolAction(t, f.hub).Data.Handover.Successor
			if _, err := fleet.ValidateSubmission(request); err != nil {
				t.Fatal(err)
			}
			prefix := strings.TrimRight(f.holder.Request.Brief, "\n")
			if !strings.HasPrefix(request.Brief, prefix) {
				t.Fatal("original instructions changed")
			}
			if space == 0 {
				if len(request.Brief) != hubSpawnMaxBriefBytes {
					t.Fatal("lost original continuation")
				}
				return
			}
			if space == 1024 && !strings.Contains(request.Brief, "another host") {
				t.Fatal("missing host advice")
			}
			for _, want := range []string{"doc get " + key, host + ":jobs/" + job + "/", "2 files (123 bytes)"} {
				if !strings.Contains(request.Brief, want) {
					t.Errorf("missing %q", want)
				}
			}
			if strings.Contains(request.Brief, strings.Repeat("a", 100)) {
				t.Fatal("partial inventory entry")
			}
		})
	}
}

func TestHandoverJobNotesCompactFailure(t *testing.T) {
	for _, tc := range []struct {
		outcome string
		budget  int
		counts  bool
	}{
		{"unavailable", 100, false}, {"save_failed", 100, true}, {"save_failed", 180, true},
	} {
		t.Run(fmt.Sprintf("%s-%d", tc.outcome, tc.budget), func(t *testing.T) {
			notes := nodeJobNotesResult{Outcome: tc.outcome}
			if tc.counts {
				notes.Reason = "save_failed"
				notes.Partial = true
				notes.Left = 2
				notes.LeftBytes = 123
			}
			paragraph := handoverJobParagraph("source", "sample", &notes, tc.budget)
			if len(paragraph) > tc.budget || !strings.Contains(paragraph, "source:jobs/sample/") || !strings.Contains(paragraph, "could not be saved") {
				t.Fatalf("missing failure or folder in %q", paragraph)
			}
			if tc.counts && (!strings.Contains(paragraph, "partial") || !strings.Contains(paragraph, "2 files") || !strings.Contains(paragraph, "123 bytes")) {
				t.Errorf("missing partial totals in %q", paragraph)
			}
		})
	}
}
