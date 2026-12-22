package fleet

import (
	"context"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

// hk 9755: a node restarted between tab create and the brief once left the
// pane idle forever, because no local record named it. The spawn therefore
// writes job.pane_opened right after the create answers, before anything runs
// in the pane, and job.brief_submitting right before the first call that can
// type the brief.

// ledgerKinds is the job's event kinds in ledger sequence order.
func ledgerKinds(t *testing.T, a *App, job string) []string {
	t.Helper()
	events, err := a.ledger().Events(t.Context(), job)
	if err != nil {
		t.Fatal(err)
	}
	kinds := make([]string, 0, len(events))
	for _, ev := range events {
		kinds = append(kinds, ev.Kind)
	}
	return kinds
}

func ledgerPayload(t *testing.T, a *App, job, kind string) map[string]any {
	t.Helper()
	events, err := a.ledger().Events(t.Context(), job)
	if err != nil {
		t.Fatal(err)
	}
	for _, ev := range events {
		if ev.Kind == kind {
			return ev.Payload
		}
	}
	return nil
}

// A landed spawn records the pane it opened and the brief's submission, in
// order, before the job.spawned receipt, and the pane record names everything
// the restart settle needs to prove the pane its own.
func TestSpawnRecordsPaneOpenedAndBriefSubmittingBeforeSpawned_hk9755(t *testing.T) {
	a, s, _, _ := cmdFixture(t)
	ctx := WithSpawnNodeRequestID(context.Background(), "req-9755")
	if e := a.Spawn(ctx, s); e != nil {
		t.Fatal(e)
	}
	kinds := ledgerKinds(t, a, s.Job)
	opened, submitting, spawned := slices.Index(kinds, "job.pane_opened"), slices.Index(kinds, "job.brief_submitting"), slices.Index(kinds, "job.spawned")
	if opened < 0 || submitting < 0 || spawned < 0 {
		t.Fatalf("kinds %v, want pane_opened, brief_submitting and spawned", kinds)
	}
	if !(opened < submitting && submitting < spawned) {
		t.Fatalf("order %v, want pane_opened before brief_submitting before spawned", kinds)
	}
	p := ledgerPayload(t, a, s.Job, "job.pane_opened")
	for key, want := range map[string]string{"pane_id": "w:p1", "tab_id": "w:t1", "label": s.Label, "cwd": s.CWD, "workspace": "workspace", "kind": "cmd", "node_request_id": "req-9755"} {
		if str(p, key) != want {
			t.Fatalf("pane_opened %s = %q, want %q (payload %v)", key, str(p, key), want, p)
		}
	}
	if str(p, "herdr_session") == "" {
		t.Fatalf("pane_opened names no herdr session: %v", p)
	}
	b := ledgerPayload(t, a, s.Job, "job.brief_submitting")
	if str(b, "node_request_id") != "req-9755" || str(b, "pane_id") != "w:p1" {
		t.Fatalf("brief_submitting payload %v", b)
	}
}

// A spawn with no hub request binding writes the records without the request
// key, the shape a local spawn's record has.
func TestSpawnPaneOpenedWithoutRequestBindingOmitsKey_hk9755(t *testing.T) {
	a, s, _, _ := cmdFixture(t)
	if e := a.Spawn(context.Background(), s); e != nil {
		t.Fatal(e)
	}
	p := ledgerPayload(t, a, s.Job, "job.pane_opened")
	if p == nil {
		t.Fatal("no job.pane_opened")
	}
	if _, ok := p["node_request_id"]; ok {
		t.Fatalf("unbound spawn stamped a request id: %v", p)
	}
}

// breakEvents renames the job's events directory away and leaves a file in its
// place, so every later event append fails, as a broken store makes them fail.
// It works as root, which a permission-bit failure would not.
func breakEvents(t *testing.T, a *App, job string) {
	t.Helper()
	dir := filepath.Join(a.Jobs, job, "events")
	if e := os.Rename(dir, dir+"-broken"); e != nil {
		t.Fatal(e)
	}
	if e := os.WriteFile(dir, []byte("not a directory"), 0600); e != nil {
		t.Fatal(e)
	}
}

// If the pane record cannot be written, nothing may run in the pane: the
// spawn stops there and closes the tab it created, as the launch cutoff after
// tab create does.
func TestSpawnPaneOpenedWriteFailureRunsNothingAndClosesTab_hk9755(t *testing.T) {
	a, s, f, _ := cmdFixture(t)
	original := f.Do
	f.Do = func(c Command) Result {
		r := original(c)
		if strings.HasPrefix(strings.Join(c.Args, " "), "tab create") {
			breakEvents(t, a, s.Job)
		}
		return r
	}
	e := a.Spawn(t.Context(), s)
	if e == nil {
		t.Fatal("the spawn landed although its pane record failed")
	}
	calls := callsOf(f)
	for _, c := range calls {
		if strings.HasPrefix(c, "pane run") || strings.HasPrefix(c, "agent start") || strings.HasPrefix(c, "pane send-text") || strings.HasPrefix(c, "agent prompt") {
			t.Fatalf("something ran in the pane although its record failed: %q in %v", c, calls)
		}
	}
	if !slices.Contains(calls, "tab close w:t1") && !slices.Contains(calls, "pane close w:p1") {
		t.Fatalf("the tab the spawn created was not closed: %v", calls)
	}
	if slices.Contains(ledgerKinds(t, a, s.Job), "job.spawned") {
		t.Fatal("a spawn that never started recorded a landing")
	}
}

// If the submission record cannot be written, nothing is typed into the pane;
// the spawn takes its normal failure path.
func TestSpawnBriefSubmittingWriteFailureTypesNothing_hk9755(t *testing.T) {
	a, s, f, _ := cmdFixture(t)
	original := f.Do
	armed := false
	f.Do = func(c Command) Result {
		args := strings.Join(c.Args, " ")
		if strings.HasPrefix(args, "agent wait") && !armed {
			// The harness is up and idle; the next step types the brief. Break
			// the ledger now so the submission record cannot be written.
			armed = true
			breakEvents(t, a, s.Job)
		}
		return original(c)
	}
	e := a.Spawn(t.Context(), s)
	if e == nil {
		t.Fatal("the spawn landed although its submission record failed")
	}
	for _, c := range callsOf(f) {
		if strings.HasPrefix(c, "pane send-text") || strings.HasPrefix(c, "agent prompt") {
			t.Fatalf("the brief was typed although its record failed: %q", c)
		}
	}
}
