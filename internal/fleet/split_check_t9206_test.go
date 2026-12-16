package fleet

import "testing"

// hk 9206: a reason counts only when its text is not blank, and a receipt
// replay never sets the stored reason, so it adds no spawn to the document.
// The fixtures are the hk 9188 ones (splitCheckFixture); no test touches a live
// hk or hub.

// splitCheckDoc is a split-reason document for task 42 with the given reason
// and spawn entries, each already JSON (an array's contents, without brackets).
func splitCheckDoc(reasons, spawns string) string {
	return `{"schema":"spawn-split-reason/v1","task":42,"project":"panewire","expected":"24h0m0s",` +
		`"reasons":[` + reasons + `],"spawns":[` + spawns + `]}`
}

const splitCheckDocKey = "spawn-split-reason/42"

// Acceptance 1: a document whose only reason is blank is no reason. A covered
// spawn without the flag is refused before anything is saved or sent.
func TestSplitCheckBlankReasonIsNoReason(t *testing.T) {
	for _, tc := range []struct {
		name, text string
	}{
		{"spaces", "   "},
		{"empty", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			a, s, hub, hk, _ := splitCheckFixture(t)
			hk.SetDoc(splitCheckDocKey, splitCheckDoc(`{"text":"`+tc.text+`","at":"2026-01-01T00:00:00Z","job":"j1"}`, ""))
			err := a.SubmitSpawn(t.Context(), s)
			requireSplitRefusal(t, err)
			if len(hub.got) != 0 {
				t.Fatalf("hub submissions: %d, want 0", len(hub.got))
			}
			if a.hasSubmissionReceipt(s.Job) {
				t.Fatal("a refused spawn saved a submission")
			}
			splitCheckNoWrite(t, hk)
		})
	}
}

// Acceptance 2: the same document with a receipt present (a replay) goes ahead,
// and the replay adds no spawn to the document.
func TestSplitCheckBlankReasonReplayGoesAhead(t *testing.T) {
	a, s, hub, hk, errOut := splitCheckFixture(t)
	// The first submission is uncovered, so it saves a receipt and reads no
	// document.
	hk.SetTask("42", splitCheckTask(`,"kind":"implement","expected":"23h59m0s"`))
	if err := a.SubmitSpawn(t.Context(), s); err != nil {
		t.Fatal(err)
	}
	if !a.hasSubmissionReceipt(s.Job) {
		t.Fatal("first submission saved no receipt")
	}
	hk.SetTask("42", splitCheckTask(splitCheckCovered))
	hk.SetDoc(splitCheckDocKey, splitCheckDoc(`{"text":"   ","at":"2026-01-01T00:00:00Z","job":"j1"}`, ""))
	if err := a.SubmitSpawn(t.Context(), s); err != nil {
		t.Fatalf("replay of a saved submission: %v", err)
	}
	if len(hub.got) != 2 {
		t.Fatalf("hub submissions: %d, want 2", len(hub.got))
	}
	splitCheckNoWrite(t, hk)
	if n := len(splitReasonPuts(hk, splitCheckDocKey)); n != 0 {
		t.Fatalf("document writes on a replay: %d, want 0", n)
	}
	if got := storedSplitReason(t, hk, splitCheckDocKey); len(got.Spawns) != 0 {
		t.Fatalf("document spawns %+v, want none", got.Spawns)
	}
	if errOut.Len() != 0 {
		t.Fatalf("stderr %q, want none", errOut.String())
	}
}

// Acceptance 3 (finding 1): a first submission with no flag while the task had
// no reason; a reason is stored later by another request; a replay of the first
// (receipt present, no flag) goes ahead and the document's spawns do not change.
func TestSplitCheckReplayAfterLaterReasonAddsNoSpawn(t *testing.T) {
	a, s, hub, hk, errOut := splitCheckFixture(t)
	first := s
	hk.SetTask("42", splitCheckTask(`,"kind":"implement","expected":"23h59m0s"`))
	if err := a.SubmitSpawn(t.Context(), first); err != nil {
		t.Fatal(err)
	}

	hk.SetTask("42", splitCheckTask(splitCheckCovered))
	later := s
	later.SplitReason, later.Job, later.Label = "later reason", "job-b", "job-b"
	if err := a.SubmitSpawn(t.Context(), later); err != nil {
		t.Fatal(err)
	}
	before := storedSplitReason(t, hk, splitCheckDocKey)
	if len(before.Spawns) != 1 || before.Spawns[0].Job != "job-b" {
		t.Fatalf("spawns before the replay %+v, want job-b only", before.Spawns)
	}
	puts := len(splitReasonPuts(hk, splitCheckDocKey))

	if err := a.SubmitSpawn(t.Context(), first); err != nil {
		t.Fatalf("replay of the first submission: %v", err)
	}
	if len(hub.got) != 3 || hub.got[2].RequestID != hub.got[0].RequestID {
		t.Fatalf("hub submissions %d, want the first request replayed as the third", len(hub.got))
	}
	after := storedSplitReason(t, hk, splitCheckDocKey)
	if len(after.Spawns) != len(before.Spawns) || after.Spawns[0].Request != before.Spawns[0].Request {
		t.Fatalf("spawns after the replay %+v, want %+v", after.Spawns, before.Spawns)
	}
	if n := len(splitReasonPuts(hk, splitCheckDocKey)); n != puts {
		t.Fatalf("document writes: %d, want %d", n, puts)
	}
	if errOut.Len() != 0 {
		t.Fatalf("stderr %q, want none", errOut.String())
	}
}

// Acceptance 4: a first submission (no receipt), no flag, with a nonblank stored
// reason goes ahead and adds one spawn to the document.
func TestSplitCheckFirstSubmissionUsesStoredReason(t *testing.T) {
	a, s, hub, hk, _ := splitCheckFixture(t)
	hk.SetDoc(splitCheckDocKey, splitCheckDoc(`{"text":"  x  ","at":"2026-01-01T00:00:00Z","job":"j1"}`, ""))
	if err := a.SubmitSpawn(t.Context(), s); err != nil {
		t.Fatal(err)
	}
	if len(hub.got) != 1 {
		t.Fatalf("hub submissions: %d, want 1", len(hub.got))
	}
	rec := storedSplitReason(t, hk, splitCheckDocKey)
	if len(rec.Spawns) != 1 || rec.Spawns[0].Request != hub.got[0].RequestID || rec.Spawns[0].Job != s.Job {
		t.Fatalf("spawns %+v, want one entry for job %s under request %s", rec.Spawns, s.Job, hub.got[0].RequestID)
	}
	if len(rec.Reasons) != 1 {
		t.Fatalf("reasons %+v, want the stored one kept", rec.Reasons)
	}
}

// A document whose entries include one nonblank reason holds a reason, whatever
// blank entries it also has.
func TestSplitCheckOneNonblankReasonAmongBlanksCounts(t *testing.T) {
	a, s, hub, hk, _ := splitCheckFixture(t)
	hk.SetDoc(splitCheckDocKey, splitCheckDoc(
		`{"text":"","at":"2026-01-01T00:00:00Z","job":"j1"},`+
			`{"text":"x","at":"2026-01-02T00:00:00Z","job":"j2"}`, ""))
	if err := a.SubmitSpawn(t.Context(), s); err != nil {
		t.Fatal(err)
	}
	if len(hub.got) != 1 {
		t.Fatalf("hub submissions: %d, want 1", len(hub.got))
	}
	if rec := storedSplitReason(t, hk, splitCheckDocKey); len(rec.Spawns) != 1 {
		t.Fatalf("spawns %+v, want one entry", rec.Spawns)
	}
}
