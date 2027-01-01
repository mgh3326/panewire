package panewire

import (
	"bytes"
	"encoding/json"
	"fmt"
	"log/slog"
	"strings"
	"testing"
	"testing/synctest"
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

// sizeHandoverQuestionBrief leaves remaining bytes after the shortest
// reminder, before the job folder note.
func sizeHandoverQuestionBrief(t *testing.T, f *quotaReplaceFixture, stop poolExhaustion, check map[string]any, remaining int) {
	t.Helper()
	next, _, ok := quotaReplacementJob(f.job)
	if !ok {
		t.Fatal("missing successor")
	}
	var read nodeHandoverCheckResult
	if err := json.Unmarshal(mustJSON(check), &read); err != nil {
		t.Fatal(err)
	}
	base, err := handoverSuccessorRequest(f.holder.Request, f.job, next, handoverExclude(stop), spawnHolderHost(f.holder), stop, read, nil)
	if err != nil {
		t.Fatal(err)
	}
	free := hubSpawnMaxBriefBytes - len(base.Brief) - len(handoverQuestionParagraph(f.job, ""))
	f.holder.Request.Brief += strings.Repeat("x", free-remaining)
}

func TestPoolHandoverQuestionTwoStopBriefBudget(t *testing.T) {
	const job = "sample"
	f := handoverSnapshotFixture(t, job, 1, time.Hour)
	stop := window5h()
	check := handoverReadReply(job)
	sizeHandoverQuestionBrief(t, f, stop, check, 16<<10)
	original := f.holder.Request.Brief
	if result := sweepHandover(t, f, stop, check); result.action != poolJobQueued {
		t.Fatal(result)
	}
	row := readOnlyPoolAction(t, f.hub)
	first := row.Data.Handover
	next := first.Job
	folder := handoverJobParagraph(spawnHolderHost(f.holder), job, nil, 4<<10)
	beforeFolder, found := strings.CutSuffix(first.Successor.Brief, folder)
	if !found || !first.QuestionHandled || !strings.Contains(beforeFolder, handoverReminder) || hubSpawnMaxBriefBytes-len(beforeFolder) != 16<<10 {
		t.Fatal("the first reminder should leave exactly 16 KiB before the folder note")
	}

	// Submit and settle the first replacement. The fixture node hosts the
	// next attempt too, so it can answer the second checkout probe.
	closeHandover(t, f, row)
	finishSettled(t, f)
	task, err := f.hub.inbox.store.latestSpawnForJob(t.Context(), next)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.hub.inbox.store.completeSpawn(t.Context(), task, f.holder.Outcome, f.hub.now()); err != nil {
		t.Fatal(err)
	}
	finishSettled(t, f)
	f.holder, err = f.hub.inbox.store.latestSpawnForJob(t.Context(), next)
	if err != nil {
		t.Fatal(err)
	}
	f.jobs.mu.Lock()
	f.jobs.records[next] = map[string]any{"state": "spawned", "pool": stop.Pool}
	f.jobs.mu.Unlock()
	f.job = next
	configureHandoverFixture(f, next, 1, time.Hour)
	stop.Reset = stop.Reset.Add(time.Hour)
	// Use every path slot and every byte allowed in a snapshot response.
	paths := make([]string, nodeHandoverSnapshotMaxListed)
	left := nodeHandoverSnapshotListBytes
	for i := range paths {
		size := left / (len(paths) - i)
		paths[i] = fmt.Sprintf("%02d", i) + strings.Repeat("a", size-2)
		left -= len(paths[i])
	}
	snapshot := handoverSnapshotReply(next)
	snapshot["untracked"] = paths
	result := sweepHandoverSnapshot(t, f, stop, map[string]any{"outcome": handoverDirty}, snapshot)
	if result.action != poolJobQueued {
		t.Fatalf("second stop: %+v", result)
	}
	second := readOnlyPoolAction(t, f.hub).Data.Handover
	continuation, preserved := strings.CutPrefix(second.Successor.Brief, first.Successor.Brief)
	if !preserved || !strings.HasPrefix(first.Successor.Brief, original) {
		t.Fatal("second hand-over changed previous instructions")
	}
	if second.Snapshot == nil || !strings.Contains(continuation, strings.Join(paths, ", ")) {
		t.Fatal("second hand-over lost snapshot paths")
	}
}

func TestPoolHandoverQuestionBriefBudget(t *testing.T) {
	const job = "sample"
	f := handoverFixture(t, job, 1, 0)
	host := spawnHolderHost(f.holder)
	fileHandoverEvent(t, f, host, f.holder.Outcome.Pane, f.holder.Owner, "question-a", "decision", strings.Repeat("x", 1024), f.hub.now())
	exhaustion := window5h()
	check := handoverReadReply(job)
	sizeHandoverQuestionBrief(t, f, exhaustion, check, 16<<10)
	var logs bytes.Buffer
	f.hub.logger = slog.New(slog.NewTextHandler(&logs, nil))
	if result := sweepHandover(t, f, exhaustion, check); result.action != poolJobQueued {
		t.Fatal(result)
	}
	row := readOnlyPoolAction(t, f.hub).Data.Handover
	brief := row.Successor.Brief
	if !row.QuestionHandled || !strings.Contains(brief, handoverReminder) || strings.Contains(brief, "question-a") ||
		!strings.Contains(brief, "old job folder") || strings.Count(logs.String(), "level=WARN") != 1 {
		t.Fatalf("logs=%s brief bytes=%d", logs.String(), len(brief))
	}
}

func TestPoolHandoverJobNotesBriefBudget(t *testing.T) {
	const job = "sample"
	for _, space := range []int{(16 << 10) + 1024, (16 << 10) + 512, 1024, 512, 220, 1, 0} {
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
			if space == (16<<10)+512 || space == 512 || space == 0 {
				fileHandoverEvent(t, f, host, f.holder.Outcome.Pane, job, "tight", "decision", strings.Repeat("x", 110), f.hub.now())
			}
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
			prefix := f.holder.Request.Brief
			if !strings.HasPrefix(request.Brief, prefix) {
				t.Fatal("original instructions changed")
			}
			if space <= 1 {
				// An empty inbox can also mean that a decision is still in transit.
				if readOnlyPoolAction(t, f.hub).Data.Handover.QuestionHandled {
					t.Fatal("no room for a reminder")
				}
				if len(request.Brief) != hubSpawnMaxBriefBytes-space {
					t.Fatal("lost original continuation")
				}
				return
			}
			if space == 512 && (readOnlyPoolAction(t, f.hub).Data.Handover.QuestionHandled || strings.Contains(request.Brief, handoverReminder)) {
				t.Fatal("a tight brief lost its question guard")
			}
			if space == (16<<10)+512 && (strings.Contains(request.Brief, "Earlier question") || !strings.Contains(request.Brief, handoverReminder)) {
				t.Fatal("question displaced saved notes")
			}
			if (space == 1024 || space == (16<<10)+1024) && !strings.Contains(request.Brief, "another host") {
				t.Fatal("missing host advice")
			}
			for _, want := range []string{"doc get " + key, host + ":jobs/" + job + "/", "2 files (123 bytes)"} {
				if !strings.Contains(request.Brief, want) {
					t.Errorf("missing %q", want)
				}
			}
			if space >= 16<<10 {
				for _, file := range reply.Largest {
					if !strings.Contains(request.Brief, fmt.Sprintf(" %s (%d bytes).", file.Path, file.Size)) {
						t.Fatal("missing complete saved-notes inventory entry")
					}
				}
			} else if strings.Contains(request.Brief, strings.Repeat("a", 100)) {
				t.Fatal("partial inventory entry")
			}
		})
	}
}

func TestHandoverJobNotesParagraphBudgets(t *testing.T) {
	const folder = "source:jobs/sample/"
	key := "handover-notes/sample/sha256/" + digest("body")
	for _, tc := range []struct {
		name, status string
		counts       bool
	}{
		{"old node", "", false},
		{"saved", "doc get " + key, true},
		{"none", "No eligible notes", true},
		{"save_failed", "could not be saved", true},
		{"unavailable", "could not be saved", false},
		{"not-a-job", "folder was missing", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var notes *nodeJobNotesResult
			if tc.name != "old node" {
				notes = &nodeJobNotesResult{Outcome: tc.name}
			}
			facts := []string{folder}
			if tc.status != "" {
				facts = append(facts, tc.status)
			}
			if tc.name == "saved" {
				notes.Key = key
				notes.Saved = 1
			}
			if tc.name == "save_failed" {
				notes.Reason = "save_failed"
			}
			if tc.counts {
				notes.Partial = true
				notes.Left = 2
				notes.LeftBytes = 123
				notes.Largest = []jobNoteFile{{"file.bin", 120}, {"second.dat", 3}}
				facts = append(facts, "partial", "2 files", "123 bytes")
			}
			requiredAt := 100
			if tc.name == "not-a-job" || notes == nil {
				requiredAt = 60
			}
			if tc.name == "saved" {
				requiredAt = 200
			}
			seen := make(map[string]bool)
			for budget := 0; budget <= 4<<10; budget++ {
				para := handoverJobParagraph("source", "sample", notes, budget)
				if len(para) > budget {
					t.Fatalf("%d bytes with %d available", len(para), budget)
				}
				for _, fact := range facts {
					if strings.Contains(para, fact) {
						seen[fact] = true
					} else if seen[fact] || budget >= requiredAt {
						t.Fatalf("lost %q at %d bytes: %q", fact, budget, para)
					}
				}
			}
		})
	}
}

// Hold the writer slot so the command uses its real deadline, with no socket
// or wall-clock wait. The hub must also allow time for delivery of the result.
func TestPoolHandoverJobNotesReplyBudget(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		agent := &hubAgent{}
		agent.writeMu.Lock()
		defer agent.writeMu.Unlock()
		hub := &HubServer{
			logger: slog.New(slog.DiscardHandler),
			nodes: map[string]*hubNodeRecord{
				"source": {agent: agent, capabilities: map[string]bool{hubCapabilityJobNotes: true}},
			},
		}
		start := time.Now()
		hub.handoverJobNotes(t.Context(), "source", "sample", "1")
		if waited := time.Since(start); waited <= nodeCommandRunBudget(nodeCommandJobNotesSave) {
			t.Fatalf("hub wait %v leaves no delivery time", waited)
		}
		hub.nodeCommandWait = time.Second
		start = time.Now()
		hub.handoverJobNotes(t.Context(), "source", "sample", "1")
		if waited := time.Since(start); waited != time.Second {
			t.Fatalf("override waited %v", waited)
		}
	})
}
