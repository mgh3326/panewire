package fleet

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"
)

// hk 11787 (operator decision 662): the node tells the owner lane once about a
// folder condition (f) kept. The numbers below are the brief's Acceptance list.

// seedKept builds a finished job dir of owner that the gate keeps only for the
// file rel of size bytes. An empty owner is a spawn receipt that names none.
func (r *ttlRig) seedKept(id, owner, rel string, size int) {
	r.t.Helper()
	if owner == "" {
		r.seedJob(id)
	} else {
		r.seedOwnedJob(id, owner)
		r.store.records[id]["state"] = "completed"
	}
	r.write(id, rel, bytes.Repeat([]byte("x"), size))
	r.age(id)
}

// toldPass is one pass of the node's: the pass, then the notice, at base+73h
// or the rig's later clock.
func (r *ttlRig) toldPass(p *JobDirTTL) {
	r.t.Helper()
	var got *JobDirListing
	p.TTL, p.Apply, p.Listing = DefaultJobDirTTL, true, func(l JobDirListing) { got = &l }
	if _, err := r.passWith(p); err != nil {
		r.t.Fatal(err)
	}
	if got == nil {
		r.t.Fatal("the pass gave no listing")
	}
	p.TellKeptWork(context.Background(), r.a, *got)
}

// notices are the arguments of every emit so far.
func (r *ttlRig) notices() [][]string {
	var out [][]string
	for _, c := range r.a.Runner.(*fakeRunner).Calls {
		if c.Name == "panewire" && len(c.Args) > 0 && c.Args[0] == "emit" {
			out = append(out, c.Args)
		}
	}
	return out
}

func (r *ttlRig) answerEmit(answer *Result) {
	runner := r.a.Runner.(*fakeRunner)
	base := runner.Do
	runner.Do = func(c Command) Result {
		if c.Name == "panewire" {
			return *answer
		}
		return base(c)
	}
}

func (r *ttlRig) toldDir() string { return filepath.Join(filepath.Dir(r.a.Jobs), "job-dir-told") }

// toldJobs are the names of the folders with a record, in name order.
func (r *ttlRig) toldJobs() []string {
	r.t.Helper()
	entries, err := os.ReadDir(r.toldDir())
	if err != nil && !os.IsNotExist(err) {
		r.t.Fatal(err)
	}
	var jobs []string
	for _, entry := range entries {
		jobs = append(jobs, strings.TrimSuffix(entry.Name(), ".json"))
	}
	return jobs
}

// noticeByLane maps the lane of each notice from index from on to its text.
func noticeByLane(t *testing.T, notices [][]string, from int) map[string]string {
	t.Helper()
	out := map[string]string{}
	for _, args := range notices[from:] {
		lane := emitArg(args, "--lane")
		if _, twice := out[lane]; twice {
			t.Fatalf("lane %s got two messages in one pass: %v", lane, notices[from:])
		}
		if emitArg(args, "--kind") != "lane.event" || emitArg(args, "--type") != "findings" {
			t.Fatalf("notice %v", args)
		}
		out[lane] = emitArg(args, "--text")
	}
	return out
}

// Acceptance 1, 2 and the folder half of 6.
func TestJobDirToldOncePerFolderAndLane(t *testing.T) {
	r := newTTLRig(t)
	r.seedKept("a-files", "lane-a", "out/model.zip", 300)
	r.seedKept("a-copy", "lane-a", "tree/.git/HEAD", 20)
	r.seedKept("b-files", "lane-b", "work.patch", 40)
	r.seedKept("unowned", "", "model.glb", 50)
	r.seedYoungJob("young")
	before := map[string]jobDirShape{}
	for _, id := range []string{"a-files", "a-copy", "b-files", "unowned"} {
		shape, err := jobDirShapeOf(r.dir(id))
		if err != nil {
			t.Fatal(err)
		}
		before[id] = shape
	}
	p := &JobDirTTL{}
	r.toldPass(p)

	sizes := func(id string) string { return fmt.Sprintf("%d bytes", before[id].bytes) }
	got := noticeByLane(t, r.notices(), 0)
	if len(got) != 3 {
		t.Fatalf("notices = %v, want one for lane-a, lane-b and the fallback", got)
	}
	host, err := os.Hostname()
	if err != nil {
		t.Fatal(err)
	}
	for lane, want := range map[string][]string{
		"lane-a": {
			"a-files (work-files, " + sizes("a-files") + ")", "a-copy (work-copy, " + sizes("a-copy") + ")",
			"copy what is still needed", "`panewire job-dirs dispose --lane lane-a --job a-files --note TEXT`", "--apply --plan ID",
			"push or move the work, then remove the copy",
		},
		"lane-b":              {"b-files (work-files, " + sizes("b-files") + ")", "`panewire job-dirs dispose --lane lane-b --job b-files --note TEXT`"},
		stalePaneFallbackLane: {"unowned (work-files, " + sizes("unowned") + ")", "--lane " + stalePaneFallbackLane + " --job unowned --note TEXT --no-owner`"},
	} {
		text := got[lane]
		for _, part := range append(want, "host "+host, "Nothing deletes these folders by itself") {
			if !strings.Contains(text, part) {
				t.Errorf("lane %s: text lacks %q:\n%s", lane, part, text)
			}
		}
		for _, other := range []string{"a-files (", "a-copy (", "b-files (", "unowned (", "young"} {
			if strings.Contains(text, other) && !slices.ContainsFunc(want, func(w string) bool { return strings.HasPrefix(w, other) }) {
				t.Errorf("lane %s: text names %q:\n%s", lane, other, text)
			}
		}
	}
	if strings.Contains(got["lane-b"], "work-copy") {
		t.Errorf("lane-b was advised on a work copy it has none of: %s", got["lane-b"])
	}
	if got := r.toldJobs(); !slices.Equal(got, []string{"a-copy", "a-files", "b-files", "unowned"}) {
		t.Fatalf("records = %v", got)
	}
	record := filepath.Join(r.toldDir(), "a-files.json")
	info, err := os.Stat(record)
	if err != nil || info.Mode().Perm() != 0600 {
		t.Fatalf("record %v, %v", info, err)
	}
	body, err := os.ReadFile(record)
	if err != nil {
		t.Fatal(err)
	}
	if want := `{"job":"a-files","reason":"work-files","at":"` + r.now.UTC().Format(time.RFC3339) + `"}`; string(body) != want {
		t.Fatalf("record = %s, want %s", body, want)
	}
	for id, was := range before {
		shape, err := jobDirShapeOf(r.dir(id))
		if err != nil || !shape.same(was) {
			t.Fatalf("%s changed: %+v, was %+v (%v)", id, shape, was, err)
		}
	}

	r.now = r.now.Add(time.Hour)
	r.toldPass(p)
	if n := len(r.notices()); n != 3 {
		t.Fatalf("the next pass sent %d more", n-3)
	}
	// Told as work-files, now a work copy.
	r.write("a-files", "tree/.git", []byte("gitdir: /elsewhere\n"))
	r.age("a-files")
	r.toldPass(p)
	if n := len(r.notices()); n != 3 {
		t.Fatalf("a folder that changed its reason was told again: %v", r.notices()[3:])
	}
	r.seedKept("a-new", "lane-a", "model.blend", 10)
	// Its events are as new as the clock, so the TTL passes before it is kept
	// for its work.
	r.now = r.now.Add(73 * time.Hour)
	r.toldPass(p)
	again := noticeByLane(t, r.notices(), 3)
	if len(again) != 1 || !strings.Contains(again["lane-a"], "a-new (work-files, ") || !strings.Contains(again["lane-a"], "--job a-new --note") || strings.Contains(again["lane-a"], "a-files (") {
		t.Fatalf("new folder's notice = %v", again)
	}
}

// Acceptance 3.
func TestJobDirToldAtMostTwentyLargestFirst(t *testing.T) {
	r := newTTLRig(t)
	var ids []string
	for i := range 25 {
		id := fmt.Sprintf("j%02d", i)
		ids = append(ids, id)
		r.seedKept(id, "lane-a", "model.zip", 1000*(i+1))
	}
	slices.Reverse(ids) // largest first
	p := &JobDirTTL{}
	for _, want := range [][]string{ids[:20], ids[20:]} {
		n := len(r.notices())
		r.toldPass(p)
		if len(r.notices()) != n+1 {
			t.Fatalf("sent %d messages", len(r.notices())-n)
		}
		text := emitArg(r.notices()[n], "--text")
		if !strings.Contains(text, "--job "+strings.Join(want, ",")+" --note") {
			t.Fatalf("want %v in size order:\n%s", want, text)
		}
		for _, id := range ids {
			if strings.Contains(text, id+" (") != slices.Contains(want, id) {
				t.Fatalf("folder %s: want in message %t:\n%s", id, slices.Contains(want, id), text)
			}
		}
	}
	r.toldPass(p)
	if len(r.notices()) != 2 || len(r.toldJobs()) != 25 {
		t.Fatalf("%d messages, %d records", len(r.notices()), len(r.toldJobs()))
	}
}

// The notice reads every folder the pass kept for its work, not only the rows
// the kept listing has room for.
func TestJobDirToldReadsPastTheListingRowLimit(t *testing.T) {
	b := newJobDirListingBuilder()
	for i, reason := range []string{"too-young", "work-files", "work-copy"} {
		b.keep("", "", fmt.Sprintf("j%d", i), jobDirVerdict{reason: reason, shapeOK: true, shape: jobDirShape{bytes: int64(100 - i)}})
	}
	l := b.finish(time.Now(), "", DefaultJobDirTTL, JobDirTTLSummary{Keep: 3}, 1)
	var names []string
	for _, row := range l.work {
		names = append(names, row.Name)
	}
	if len(l.Rows) != 1 || !slices.Equal(names, []string{"j1", "j2"}) {
		t.Fatalf("rows %d, work %v", len(l.Rows), names)
	}
}

// Acceptance 4.
func TestJobDirToldFailedSendAndRecord(t *testing.T) {
	r := newTTLRig(t)
	r.seedKept("j1", "lane-a", "model.zip", 10)
	answer := Result{Code: 1, Err: "emit: event file could not be written"}
	r.answerEmit(&answer)
	var errs bytes.Buffer
	r.a.Err = &errs
	warnings := func() int { return strings.Count(errs.String(), "kept job folder notice") }
	p := &JobDirTTL{}
	for range 3 {
		r.toldPass(p)
	}
	if len(r.notices()) != 3 || len(r.toldJobs()) != 0 || warnings() != 1 {
		t.Fatalf("%d sends, records %v, warnings:\n%s", len(r.notices()), r.toldJobs(), errs.String())
	}
	answer = Result{}
	r.toldPass(p)
	if len(r.notices()) != 4 || !slices.Equal(r.toldJobs(), []string{"j1"}) {
		t.Fatalf("%d sends, records %v", len(r.notices()), r.toldJobs())
	}

	// A record that cannot be written: a file stands where its directory goes.
	if err := os.RemoveAll(r.toldDir()); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(r.toldDir(), nil, 0600); err != nil {
		t.Fatal(err)
	}
	r.toldPass(p)
	answer = Result{Code: 2, Err: "emit: duplicate event_id"}
	r.toldPass(p)
	sent := r.notices()
	if len(sent) != 6 || warnings() != 2 {
		t.Fatalf("%d sends, warnings:\n%s", len(sent), errs.String())
	}
	if first, next := emitArg(sent[4], "--event-id"), emitArg(sent[5], "--event-id"); first == "" || first != next || first != emitArg(sent[0], "--event-id") {
		t.Fatalf("event ids %q then %q, first %q", first, next, emitArg(sent[0], "--event-id"))
	}
	// The duplicate answer counts as sent, so only the record was missing.
	if err := os.Remove(r.toldDir()); err != nil {
		t.Fatal(err)
	}
	r.toldPass(p)
	r.toldPass(p)
	if len(r.notices()) != 7 || !slices.Equal(r.toldJobs(), []string{"j1"}) || warnings() != 2 {
		t.Fatalf("%d sends, records %v, warnings:\n%s", len(r.notices()), r.toldJobs(), errs.String())
	}
}

func TestJobDirToldEventIDFollowsHostLaneAndNames(t *testing.T) {
	rows := func(names ...string) []JobDirListingRow {
		var out []JobDirListingRow
		for _, name := range names {
			out = append(out, JobDirListingRow{Name: name})
		}
		return out
	}
	id := jobDirToldEventID("h", "lane-a", rows("j1", "j2"))
	if id != jobDirToldEventID("h", "lane-a", rows("j2", "j1")) {
		t.Fatal("the id follows the order of the names")
	}
	for name, other := range map[string]string{
		"host":  jobDirToldEventID("h2", "lane-a", rows("j1", "j2")),
		"lane":  jobDirToldEventID("h", "lane-b", rows("j1", "j2")),
		"names": jobDirToldEventID("h", "lane-a", rows("j1")),
	} {
		if other == id {
			t.Errorf("another %s gives the same id", name)
		}
	}
}

// Acceptance 5.
func TestJobDirToldOnlyByAnApplyingNodePass(t *testing.T) {
	seed := func(t *testing.T) *ttlRig {
		r := newTTLRig(t)
		r.seedKept("j1", "owner", "model.zip", 10)
		r.now = r.base.Add(73 * time.Hour)
		return r
	}
	silent := func(t *testing.T, r *ttlRig) {
		t.Helper()
		if _, err := os.Lstat(r.toldDir()); len(r.notices()) != 0 || !os.IsNotExist(err) {
			t.Fatalf("notices %v, record dir %v", r.notices(), err)
		}
	}
	t.Run("a dry run", func(t *testing.T) {
		r := seed(t)
		listing, out := r.listingPass(false)
		wantKeep(t, r, out, "j1", "work-files")
		(&JobDirTTL{TTL: DefaultJobDirTTL}).TellKeptWork(context.Background(), r.a, listing)
		silent(t, r)
	})
	t.Run("the CLI pass", func(t *testing.T) {
		r := seed(t)
		var out bytes.Buffer
		r.a.Out = &out
		if err := r.a.Run(context.Background(), []string{"reap", "--apply", "--expire-job-dirs"}); err != nil {
			t.Fatal(err)
		}
		wantKeep(t, r, out.String(), "j1", "work-files")
		silent(t, r)
	})
	t.Run("the at-end pass", func(t *testing.T) {
		r := seed(t)
		p := &JobDirTTL{RelayOwed: func(context.Context, string) (bool, error) { return false, nil }}
		if reason := p.ExpireEnded(context.Background(), r.a, "j1"); reason != "work-files" {
			t.Fatalf("reason %s", reason)
		}
		silent(t, r)
	})
	t.Run("a disposal", func(t *testing.T) {
		r := seed(t)
		_, id := r.planOf("j1")
		if out, code := r.apply(id, "j1"); code != 0 || r.exists("j1") {
			t.Fatalf("apply exit=%d:\n%s", code, out)
		}
		silent(t, r)
	})
}

// Acceptance 6.
func TestJobDirToldRecordOfARemovedFolderGoes(t *testing.T) {
	r := newTTLRig(t)
	r.seedKept("j1", "lane-a", "model.zip", 10)
	r.seedKept("j2", "lane-a", "model.zip", 10)
	p := &JobDirTTL{}
	r.toldPass(p)
	// A file that is no record stays.
	other := filepath.Join(r.toldDir(), "notes.txt")
	if err := os.WriteFile(other, nil, 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.RemoveAll(r.dir("j1")); err != nil {
		t.Fatal(err)
	}
	r.toldPass(p)
	if got := r.toldJobs(); !slices.Equal(got, []string{"j2", "notes.txt"}) {
		t.Fatalf("records = %v", got)
	}

	// The jobs root cannot be listed: a file stands where it was.
	if err := os.Rename(r.a.Jobs, r.a.Jobs+".away"); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(r.a.Jobs, nil, 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := os.ReadDir(r.a.Jobs); err == nil || os.IsNotExist(err) {
		t.Fatalf("jobs root still lists: %v", err)
	}
	p.TellKeptWork(context.Background(), r.a, JobDirListing{})
	// Nor does a jobs root that is gone say anything of the folders.
	if err := os.Remove(r.a.Jobs); err != nil {
		t.Fatal(err)
	}
	p.TellKeptWork(context.Background(), r.a, JobDirListing{})
	if _, err := os.Stat(filepath.Join(r.toldDir(), "j2.json")); err != nil {
		t.Fatal(err)
	}
}

// The record is beside the jobs root, so a folder with no events/ is recorded
// too, and gains nothing.
func TestJobDirToldFolderWithoutEvents(t *testing.T) {
	r := newTTLRig(t)
	r.seedSubmission("j1")
	r.write("j1", "model.zip", []byte("x"))
	r.age("j1")
	r.store.records["j1"] = map[string]any{"job_id": "j1", "task_id": "42", "state": "completed"}
	p := &JobDirTTL{}
	r.toldPass(p)
	if !slices.Equal(r.toldJobs(), []string{"j1"}) || emitArg(r.notices()[0], "--lane") != "owner" {
		t.Fatalf("records %v, notices %v", r.toldJobs(), r.notices())
	}
	var files []string
	if err := filepath.WalkDir(r.dir("j1"), func(path string, d fs.DirEntry, err error) error {
		if err == nil && !d.IsDir() {
			files = append(files, filepath.Base(path))
		}
		return err
	}); err != nil {
		t.Fatal(err)
	}
	slices.Sort(files)
	if want := []string{"brief.md", "model.zip", "spawn.out", "submission.json"}; !slices.Equal(files, want) {
		t.Fatalf("files = %v", files)
	}
	var record map[string]string
	body, err := os.ReadFile(filepath.Join(r.toldDir(), "j1.json"))
	if err != nil || json.Unmarshal(body, &record) != nil || record["reason"] != "work-files" {
		t.Fatalf("record %s, %v", body, err)
	}
}
