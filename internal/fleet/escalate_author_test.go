package fleet

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// ladderRows is one family's catalog: sonnet climbs to xhigh (an escalation
// rung), opus stops at the claude cap (high) and fable is the next model.
func ladderRows() []CatalogRow {
	return []CatalogRow{
		{Profile: "sonnet", Effort: "high", Grade: "A", Pool: "claude", Gate: "default", ModelID: "sonnet-m"},
		{Profile: "sonnet", Effort: "xhigh", Grade: "A+", Pool: "claude", Gate: "escalation", ModelID: "sonnet-m"},
		{Profile: "sonnet", Effort: "max", Grade: "A+", Pool: "claude", Gate: "escalation", ModelID: "sonnet-m"},
		{Profile: "opus", Effort: "high", Grade: "S+", Pool: "claude", Gate: "default", ModelID: "opus-m"},
		{Profile: "opus", Effort: "xhigh", Grade: "S+", Pool: "claude", Gate: "escalation", ModelID: "opus-m"},
		{Profile: "fable", Effort: "medium", Grade: "S+", Pool: "claude", Gate: "default", ModelID: "fable-m"},
		{Profile: "fable", Effort: "high", Grade: "S+", Pool: "claude", Gate: "default", ModelID: "fable-m"},
	}
}

// The first step is the same model one effort up, even onto an escalation
// rung, as long as the rung covers the task grade.
func TestLadderStepSameModelNextEffort(t *testing.T) {
	a, _, _ := selFixture(t, "A", ladderRows(), map[string]PoolView{"claude": {Status: "ok", Class: "spend", Blocking: ptrF(10)}}, []string{"claude"})
	step, ok, err := a.NextLadderRung(context.Background(), LadderPick{Profile: "sonnet", Effort: "high", Pool: "claude", Family: "anthropic"}, "A", "T1")
	if err != nil || !ok {
		t.Fatalf("step=%v ok=%v err=%v", step, ok, err)
	}
	if step.Kind != ladderSameModelNextEffort || step.Pick.Profile != "sonnet" || step.Pick.Effort != "xhigh" {
		t.Fatalf("want sonnet@xhigh by %s, got %+v", ladderSameModelNextEffort, step)
	}
}

func TestLadderProfileSuffix(t *testing.T) {
	rows := []CatalogRow{
		{Pool: "devin", Profile: "devin-swe21", Effort: "high", Grade: "A", Gate: defaultGate},
		{Pool: "devin", Profile: "devin-swe21-max", Effort: "max", Grade: "A", Gate: escalationGate},
		{Pool: "agy", Profile: "agy-hydrogen-xhigh", Effort: "xhigh", Grade: "A", Gate: escalationGate},
		{Pool: "devin", Profile: "devin-swe2", Effort: "high", Grade: "A", Gate: defaultGate},
		{Pool: "devin", Profile: "devin-swe2-flash", Effort: "high", Grade: "A", Gate: defaultGate},
		{Pool: "devin", Profile: "devin-swe2-medium", Effort: "medium", Grade: "A", Gate: defaultGate},
	}
	for _, tc := range []struct {
		pool, profile, recorded, kind, want, effort string
	}{
		{"devin", "devin-swe21-medium", "high", ladderSameModelNextEffort, "devin-swe21", "high"},
		{"devin", "devin-swe21", "medium", ladderSameModelNextEffort, "devin-swe21-max", "max"},
		{"agy", "agy-hydrogen-high", "", ladderSameModelNextEffort, "agy-hydrogen-xhigh", "xhigh"},
		{"devin", "devin-swe2-flash-medium", "", ladderSameModelNextEffort, "devin-swe2-flash", "high"},
		{"devin", "devin-swe2-flash-max", "", ladderNextModelAtEntry, "devin-swe2-medium", "medium"},
	} {
		t.Run(tc.profile, func(t *testing.T) {
			a, _, _ := selFixture(t, "A", rows, nil, nil)
			from := LadderPick{Pool: tc.pool, Profile: tc.profile, Effort: tc.recorded, Family: tc.pool}
			step, ok, err := a.NextLadderRung(t.Context(), from, "A", "T1")
			if err != nil || !ok || step.Kind != tc.kind || step.Pick.Profile != tc.want || step.Pick.Effort != tc.effort {
				t.Fatalf("want %s to %s@%s, got %+v ok=%v err=%v", tc.kind, tc.want, tc.effort, step, ok, err)
			}
		})
	}
}

// A bare model's rung is the recorded effort when the catalog knows it, else
// the live bare row's: a retired row listed first decides neither.
func TestLadderBareModelRung(t *testing.T) {
	retired := "2026-01-01"
	oldMedium := CatalogRow{Pool: "devin", Profile: "devin-swe21", Effort: "medium", Grade: "A", Gate: defaultGate, RetiredAt: &retired}
	oldHigh := CatalogRow{Pool: "devin", Profile: "devin-swe21", Effort: "high", Grade: "A", Gate: defaultGate, RetiredAt: &retired}
	high := CatalogRow{Pool: "devin", Profile: "devin-swe21", Effort: "high", Grade: "A", Gate: defaultGate}
	suffixHigh := CatalogRow{Pool: "devin", Profile: "devin-swe21-high", Effort: "high", Grade: "A", Gate: defaultGate}
	maxRung := CatalogRow{Pool: "devin", Profile: "devin-swe21-max", Effort: "max", Grade: "A", Gate: escalationGate}
	nextModel := CatalogRow{Pool: "devin", Profile: "devin-ds41", Effort: "medium", Grade: "A", Gate: defaultGate}
	retiredFirst := []CatalogRow{oldMedium, high, maxRung}
	for _, tc := range []struct {
		name, recorded, want, effort string
		rows                         []CatalogRow
	}{
		{"recorded rung", "high", "devin-swe21-max", "max", retiredFirst},
		{"no record takes the live row", "", "devin-swe21-max", "max", retiredFirst},
		{"recorded no rung takes the live row", "low", "devin-swe21-max", "max", retiredFirst},
		{"recorded retired rung", "medium", "devin-swe21", "high", []CatalogRow{high, oldMedium, maxRung}},
		{"recorded suffixed rung", "max", "devin-ds41", "medium", []CatalogRow{high, maxRung, nextModel}},
		{"only retired bare rows", "", "devin-swe21-max", "max", []CatalogRow{oldHigh, suffixHigh, maxRung}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			a, _, _ := selFixture(t, "A", tc.rows, nil, nil)
			from := LadderPick{Pool: "devin", Profile: "devin-swe21", Effort: tc.recorded, Family: "devin"}
			step, ok, err := a.NextLadderRung(t.Context(), from, "A", "T1")
			if err != nil || !ok || step.Pick.Profile != tc.want || step.Pick.Effort != tc.effort {
				t.Fatalf("want %s@%s, got %+v ok=%v err=%v", tc.want, tc.effort, step, ok, err)
			}
		})
	}
}

func TestLadderProfileSuffixEligibility(t *testing.T) {
	retired := "2026-01-01"
	rows := []CatalogRow{
		{Pool: "devin", Profile: "devin-swe21-high", Effort: "high", Grade: gradeUnrated, Gate: defaultGate},
		{Pool: "devin", Profile: "devin-swe21-high", Effort: "high", Grade: "A", Gate: defaultGate, RetiredAt: &retired},
		{Pool: "devin", Profile: "devin-swe21-high", Effort: "high", Grade: "A", Gate: "consult_only"},
		{Pool: "devin", Profile: "devin-swe21-high", Effort: "high", Grade: "B", Gate: defaultGate},
		{Pool: "other", Profile: "devin-swe21-high", Effort: "high", Grade: "A", Gate: defaultGate},
		{Pool: "devin", Profile: "devin-swe21", Effort: "high", Grade: "A", Gate: defaultGate},
	}
	a, _, q := selFixture(t, "A", rows, nil, nil)
	from := LadderPick{Pool: "devin", Profile: "devin-swe21-medium", Family: "devin"}
	step, ok, err := a.NextLadderRung(t.Context(), from, "A", "T1")
	if err != nil || !ok || step.Pick.Profile != "devin-swe21" || step.Pick.Pool != "devin" {
		t.Fatalf("want eligible bare row, got %+v ok=%v err=%v", step, ok, err)
	}
	q.CatalogRows = append(rows, CatalogRow{Pool: "devin", Profile: "devin-swe21-high", Effort: "high", Grade: "A", Gate: defaultGate})
	step, ok, err = a.NextLadderRung(t.Context(), from, "A", "T1")
	if err != nil || !ok || step.Pick.Profile != "devin-swe21-high" || step.Pick.Pool != "devin" {
		t.Fatalf("want preferred suffixed row, got %+v ok=%v err=%v", step, ok, err)
	}
}

func TestLadderProfileSuffixOtherFamily(t *testing.T) {
	rows := []CatalogRow{
		{Pool: "agy", Profile: "agy-helium-xhigh", Effort: "xhigh", Grade: "A", Gate: escalationGate},
		{Pool: "agy", Profile: "agy-hydrogen-medium", Effort: "medium", Grade: "A", Gate: defaultGate},
		{Pool: "devin", Profile: "devin-swe2", Effort: "high", Grade: "A", Gate: defaultGate, ModelID: "swe-2"},
	}
	a, _, q := selFixture(t, "A", rows, nil, []string{"devin"})
	q.GateDo = gatePools(map[string]string{"devin-swe2": "devin"})
	from := LadderPick{Pool: "agy", Profile: "agy-helium-high", Family: "google"}
	step, ok, err := a.NextLadderRung(t.Context(), from, "A", "T1")
	if err != nil || !ok || step.Kind != ladderNextModelAtEntry || step.Pick.Profile != "agy-hydrogen-medium" {
		t.Fatalf("want next model at the agy cap, got %+v ok=%v err=%v", step, ok, err)
	}
	for _, profile := range []string{"agy-helium-high", "agy-helium-unknown"} {
		q.CatalogRows = rows
		if profile == "agy-helium-high" {
			q.CatalogRows = []CatalogRow{rows[0], rows[2]}
		}
		from.Profile = profile
		step, ok, err := a.NextLadderRung(t.Context(), from, "A", "T1")
		if err != nil || !ok || step.Kind != ladderOtherFamilySameGrade || step.Pick.Profile != "devin-swe2" {
			t.Fatalf("from %s want other family, got %+v ok=%v err=%v", profile, step, ok, err)
		}
	}
}

// At the family's cap the next model enters at its entry effort; a rung above
// the cap is never a step, even when the catalog has one.
func TestLadderStepStopsAtFamilyCap(t *testing.T) {
	a, _, _ := selFixture(t, "A", ladderRows(), map[string]PoolView{"claude": {Status: "ok", Class: "spend", Blocking: ptrF(10)}}, []string{"claude"})
	step, ok, err := a.NextLadderRung(context.Background(), LadderPick{Profile: "opus", Effort: "high", Pool: "claude", Family: "anthropic"}, "A", "T1")
	if err != nil || !ok {
		t.Fatalf("step=%v ok=%v err=%v", step, ok, err)
	}
	if step.Kind != ladderNextModelAtEntry || step.Pick.Profile != "fable" || step.Pick.Effort != "medium" {
		t.Fatalf("the claude cap is high: want fable@medium by %s, got %+v", ladderNextModelAtEntry, step)
	}
}

// A step never goes to a rung graded below the task.
func TestLadderStepSkipsRungsBelowTheTaskGrade(t *testing.T) {
	a, _, _ := selFixture(t, "S", ladderRows(), map[string]PoolView{"claude": {Status: "ok", Class: "spend", Blocking: ptrF(10)}}, []string{"claude"})
	step, ok, err := a.NextLadderRung(context.Background(), LadderPick{Profile: "sonnet", Effort: "high", Pool: "claude", Family: "anthropic"}, "S", "T1")
	if err != nil || !ok {
		t.Fatalf("step=%v ok=%v err=%v", step, ok, err)
	}
	// sonnet@xhigh and sonnet@max are A+, below the S task; fable@medium is S+.
	if step.Kind != ladderNextModelAtEntry || step.Pick.Profile != "fable" || step.Pick.Effort != "medium" {
		t.Fatalf("want fable@medium, got %+v", step)
	}
}

// A job that already runs above its family's cap (an operator-pinned rung)
// has no same-model step: the ladder goes on to the next model rather than
// slicing past the cap.
func TestLadderStepAboveTheCapGoesToTheNextModel(t *testing.T) {
	a, _, _ := selFixture(t, "A", ladderRows(), map[string]PoolView{"claude": {Status: "ok", Class: "spend", Blocking: ptrF(10)}}, []string{"claude"})
	step, ok, err := a.NextLadderRung(context.Background(), LadderPick{Profile: "opus", Effort: "xhigh", Pool: "claude", Family: "anthropic"}, "A", "T1")
	if err != nil || !ok {
		t.Fatalf("step=%v ok=%v err=%v", step, ok, err)
	}
	if step.Kind != ladderNextModelAtEntry || step.Pick.Profile != "fable" || step.Pick.Effort != "medium" {
		t.Fatalf("opus@xhigh is above the claude cap (high): want fable@medium by %s, got %+v", ladderNextModelAtEntry, step)
	}
}

// The top of the last family with no other family's seat is the policy's
// "no step left".
func TestLadderStepNoRungAtTheTop(t *testing.T) {
	a, _, _ := selFixture(t, "A", ladderRows(), map[string]PoolView{"claude": {Status: "ok", Class: "spend", Blocking: ptrF(10)}}, []string{"claude"})
	step, ok, err := a.NextLadderRung(context.Background(), LadderPick{Profile: "fable", Effort: "high", Pool: "claude", Family: "anthropic"}, "A", "T1")
	if err != nil {
		t.Fatal(err)
	}
	if ok {
		t.Fatalf("the top of the only family has no step: %+v", step)
	}
}

// A consult-only rung is never a ladder step: it is the wrong seat to run an
// author on.
func TestLadderStepSkipsConsultOnlyRungs(t *testing.T) {
	rows := []CatalogRow{
		{Profile: "sonnet", Effort: "high", Grade: "A", Pool: "claude", Gate: "default", ModelID: "sonnet-m"},
		{Profile: "sonnet", Effort: "xhigh", Grade: "A+", Pool: "claude", Gate: "consult_only", ModelID: "sonnet-m"},
	}
	if _, ok := ladderNextEffort(rows, LadderPick{Profile: "sonnet", Effort: "high", Pool: "claude"}, LadderFamily{Models: []string{"sonnet"}, Efforts: []string{"low", "medium", "high", "xhigh"}, LadderCap: "xhigh"}, "A"); ok {
		t.Fatal("a consult_only rung must not be a ladder step")
	}
}

// The embedded block is the policy's: every family names its models and the
// claude cap stays high for opus.
func TestLadderFamiliesPolicyBlock(t *testing.T) {
	families, err := LoadFamilies()
	if err != nil {
		t.Fatal(err)
	}
	claude := families.Families["claude"]
	if claude.LadderCap != "high" || claude.CapByModel["sonnet"] != "max" || claude.Entry != "medium" || !contains(claude.Models, "opus") {
		t.Fatalf("claude family: %+v", claude)
	}
	if families.Ladder.TriggerReviewedHeads != 3 {
		t.Fatalf("trigger: %+v", families.Ladder)
	}
}

func contains(list []string, value string) bool {
	for _, item := range list {
		if item == value {
			return true
		}
	}
	return false
}

// fakeEscalateHub answers the one route escalate-author uses.
type fakeEscalateHub struct {
	*fakeHub
	request EscalateAuthorRequest
	result  EscalateAuthorResult
	err     error
	calls   int
}

func (h *fakeEscalateHub) EscalateAuthor(_ context.Context, request EscalateAuthorRequest) (EscalateAuthorResult, error) {
	h.calls++
	h.request = request
	return h.result, h.err
}

func escalateCLIFixture(t *testing.T, fromProfile, fromEffort string, withOtherFamily bool) (*App, *fakeEscalateHub) {
	t.Helper()
	rows := ladderRows()
	if withOtherFamily {
		rows = append(rows,
			CatalogRow{Profile: "codex-sol", Effort: "high", Grade: "A+", Pool: "codex", Gate: "default", ModelID: "sol-m"},
		)
	}
	a, _, q := selFixture(t, "A", rows, map[string]PoolView{
		"claude": {Status: "ok", Class: "spend", Blocking: ptrF(10)},
		"codex":  {Status: "ok", Class: "spend", Blocking: ptrF(10)},
	}, []string{"claude", "codex"})
	q.GateDo = gatePools(map[string]string{"sonnet": "claude", "opus": "claude", "fable": "claude", "codex-sol": "codex"})
	serveRouting(t, routingDoc(routingBlockV1))
	a.JobStore.(*fakeJobStore).records["job-a"] = map[string]any{
		"job_id": "job-a", "task_id": "42", "state": "spawned", "profile": fromProfile, "effort": fromEffort,
		"pool": "claude", "family": "anthropic", "model": "sonnet-m", "owner_lane": "parent",
	}
	events := []string{}
	hub := &fakeEscalateHub{fakeHub: &fakeHub{t: t, events: &events}}
	a.Hub = hub
	return a, hub
}

func writeFindings(t *testing.T, body string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "findings.json")
	if err := os.WriteFile(path, []byte(body), 0600); err != nil {
		t.Fatal(err)
	}
	return path
}

// The CLI resolves the next rung and the consult seat, and sends both with the
// replaced job's rung so the hub can refuse a stale request.
func TestEscalateAuthorCLIResolvesRungAndConsult(t *testing.T) {
	a, hub := escalateCLIFixture(t, "sonnet", "high", true)
	hub.result = EscalateAuthorResult{Job: "job-a-l1", Rung: "sonnet@xhigh"}
	findings := writeFindings(t, `[{"ref":"r1","severity":"high","path":"x.go","line":3,"title":"t","body":"b"}]`)
	if err := a.escalateAuthorCmd(context.Background(), []string{"--task", "42", "--job", "job-a", "--pr", "mgh3326/panewire#77", "--round", "5", "--findings-file", findings}); err != nil {
		t.Fatal(err)
	}
	request := hub.request
	if request.Task != "42" || request.Job != "job-a" || request.PR != "mgh3326/panewire#77" || request.Round != 5 || request.Grade != "A" {
		t.Fatalf("request: %+v", request)
	}
	if request.FromProfile != "sonnet" || request.FromEffort != "high" {
		t.Fatalf("from: %+v", request)
	}
	if request.Profile != "sonnet" || request.Effort != "xhigh" || request.Step != ladderSameModelNextEffort {
		t.Fatalf("rung: %+v", request)
	}
	if !strings.HasPrefix(request.ConsultSeat, "codex-sol@") {
		t.Fatalf("the consult seat must be another family's, got %q", request.ConsultSeat)
	}
	var findingsSent []map[string]any
	if json.Unmarshal([]byte(request.Findings), &findingsSent) != nil || len(findingsSent) != 1 || findingsSent[0]["ref"] != "r1" {
		t.Fatalf("findings: %q", request.Findings)
	}
	if got := a.Out.(interface{ String() string }).String(); !strings.Contains(got, "ESCALATED job=job-a-l1 rung=sonnet@xhigh") {
		t.Fatalf("output: %q", got)
	}
}

// A hub refusal is rc 2: mergewake logs it and the PR goes on to its next
// round.
func TestEscalateAuthorCLIRefusalIsExitTwo(t *testing.T) {
	a, hub := escalateCLIFixture(t, "sonnet", "high", true)
	hub.result = EscalateAuthorResult{Code: "quota_refused", Reason: "every eligible account is measured exhausted"}
	err := a.escalateAuthorCmd(context.Background(), []string{"--task", "42", "--job", "job-a", "--pr", "mgh3326/panewire#77", "--round", "5", "--findings-file", writeFindings(t, `[]`)})
	if exitCode(err) != exitUsage || !strings.Contains(err.Error(), "quota_refused") {
		t.Fatalf("want rc 2 quota_refused, got %v (rc %d)", err, exitCode(err))
	}
}

// No rung left is still sent to the hub, which owns the design-lane record:
// the CLI asks for no rung and the hub answers no_rung.
func TestEscalateAuthorCLINoRungIsSentForTheRecord(t *testing.T) {
	a, hub := escalateCLIFixture(t, "fable", "high", false)
	hub.result = EscalateAuthorResult{Code: "no_rung", Reason: "the policy has no step left for this seat"}
	err := a.escalateAuthorCmd(context.Background(), []string{"--task", "42", "--job", "job-a", "--pr", "mgh3326/panewire#77", "--round", "5", "--findings-file", writeFindings(t, `[]`)})
	if exitCode(err) != exitUsage || !strings.Contains(err.Error(), "no_rung") {
		t.Fatalf("want rc 2 no_rung, got %v (rc %d)", err, exitCode(err))
	}
	if hub.calls != 1 || hub.request.Profile != "" || hub.request.Step != "" {
		t.Fatalf("the no-rung request must still reach the hub: %+v", hub.request)
	}
}

// A findings file that is not a JSON array refuses before anything is sent.
func TestEscalateAuthorCLIRejectsMalformedFindings(t *testing.T) {
	a, hub := escalateCLIFixture(t, "sonnet", "high", true)
	err := a.escalateAuthorCmd(context.Background(), []string{"--task", "42", "--job", "job-a", "--pr", "mgh3326/panewire#77", "--round", "5", "--findings-file", writeFindings(t, `{"not":"an array"}`)})
	if exitCode(err) != exitUsage || !strings.Contains(err.Error(), "JSON array") {
		t.Fatalf("want a usage refusal, got %v", err)
	}
	if hub.calls != 0 {
		t.Fatal("nothing must reach the hub")
	}
}

// A job whose record ended some other way (lost, escalated) is the hub's to
// refuse, not the CLI's: only the hub's refusal files a lane event for the
// owner, and a CLI refusal is an rc 2 no lane ever hears of (hk 5521).
func TestEscalateAuthorCLISendsADeadJobToTheHubForItsRefusal(t *testing.T) {
	for _, state := range []string{"lost", "escalated"} {
		a, hub := escalateCLIFixture(t, "sonnet", "high", true)
		a.JobStore.(*fakeJobStore).records["job-a"]["state"] = state
		hub.result = EscalateAuthorResult{Code: "job_not_live", Reason: "the job's record is " + state}
		err := a.escalateAuthorCmd(context.Background(), []string{"--task", "42", "--job", "job-a", "--pr", "mgh3326/panewire#77", "--round", "5", "--findings-file", writeFindings(t, `[]`)})
		if exitCode(err) != exitUsage || !strings.Contains(err.Error(), "job_not_live") {
			t.Fatalf("%s: want the hub's refusal code, got %v", state, err)
		}
		if hub.calls != 1 {
			t.Fatalf("%s: the call must reach the hub, calls=%d", state, hub.calls)
		}
	}
}

// An author's first READY completes its hk record, and it goes on fixing the
// PR's findings in the same pane through every later review round (hk 5521:
// pw-attempt-grant-5310 completed at 23:55:57 and sent READY for rounds 2-6
// until 00:38). A completed record is therefore not proof the author is gone:
// the CLI must send the call, and the hub, which can see the pane, decides.
func TestEscalateAuthorCLIReachesTheHubForACompletedAuthor(t *testing.T) {
	a, hub := escalateCLIFixture(t, "sonnet", "high", true)
	a.JobStore.(*fakeJobStore).records["job-a"]["state"] = "completed"
	hub.result = EscalateAuthorResult{Job: "job-a-l1", Rung: "sonnet@xhigh"}
	err := a.escalateAuthorCmd(context.Background(), []string{"--task", "42", "--job", "job-a", "--pr", "mgh3326/panewire#77", "--round", "5", "--findings-file", writeFindings(t, `[]`)})
	if err != nil {
		t.Fatalf("a completed author whose pane works on must reach the hub: %v", err)
	}
	if hub.calls != 1 || hub.request.FromProfile != "sonnet" || hub.request.Profile != "sonnet" || hub.request.Effort != "xhigh" {
		t.Fatalf("calls=%d request=%+v", hub.calls, hub.request)
	}
}

// A record that this round's ladder step already ended reaches the hub, which
// finishes or re-reports that step.
func TestEscalateAuthorCLIReplaysAStepThatEndedTheJob(t *testing.T) {
	args := []string{"--task", "42", "--job", "job-a", "--pr", "mgh3326/panewire#77", "--round", "5", "--findings-file", writeFindings(t, `[]`)}
	a, hub := escalateCLIFixture(t, "sonnet", "high", true)
	a.JobStore.(*fakeJobStore).records["job-a"]["state"] = "lost"
	a.JobStore.(*fakeJobStore).records["job-a"]["end_reason"] = LadderStepEndReason(5, "job-a-l1")
	hub.result = EscalateAuthorResult{Job: "job-a-l1", Rung: "sonnet@xhigh"}
	if err := a.escalateAuthorCmd(context.Background(), args); err != nil {
		t.Fatalf("the replay of its own step must reach the hub: %v", err)
	}
	if hub.calls != 1 {
		t.Fatalf("hub calls=%d", hub.calls)
	}
}

// A refusal after closing the pane has a distinct exit status.
func TestEscalateAuthorCLIRefusalAfterTheCloseSaysTheAuthorIsGone(t *testing.T) {
	a, hub := escalateCLIFixture(t, "sonnet", "high", true)
	hub.result = EscalateAuthorResult{Code: "quota_refused", Reason: "no account admits it", AuthorEnded: true}
	err := a.escalateAuthorCmd(context.Background(), []string{"--task", "42", "--job", "job-a", "--pr", "mgh3326/panewire#77", "--round", "5", "--findings-file", writeFindings(t, `[]`)})
	if exitCode(err) != exitFailure || !strings.Contains(err.Error(), "no confirmed author runs on task 42") {
		t.Fatalf("want rc 1 naming the ended author, got %v (rc %d)", err, exitCode(err))
	}
}

// Every refusal line ends with the hub's notice state, so a caller reads from
// the line whether the owner lane got the event.
func TestEscalateAuthorCLIPrintsNotifiedOnRefusal(t *testing.T) {
	cases := []struct {
		name   string
		result EscalateAuthorResult
		rc     int
		want   string
	}{
		{"no owner", EscalateAuthorResult{Code: "job_unknown", Reason: "no spawn operation", Notified: "none"}, exitUsage, "job_unknown: no spawn operation notified=none"},
		{"owner lane", EscalateAuthorResult{Code: "worktree_dirty", Reason: "dirty", Notified: "owner-lane"}, exitUsage, "worktree_dirty: dirty notified=owner-lane"},
		{"author ended", EscalateAuthorResult{Code: "quota_refused", Reason: "no account admits it", AuthorEnded: true, Notified: "owner-lane"}, exitFailure, "quota_refused: no account admits it (the author's pane was closed; no confirmed author runs on task 42) notified=owner-lane"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			a, hub := escalateCLIFixture(t, "sonnet", "high", true)
			hub.result = c.result
			err := a.escalateAuthorCmd(context.Background(), []string{"--task", "42", "--job", "job-a", "--pr", "mgh3326/panewire#77", "--round", "5", "--findings-file", writeFindings(t, `[]`)})
			if exitCode(err) != c.rc || err.Error() != c.want {
				t.Fatalf("want rc %d %q, got rc %d %q", c.rc, c.want, exitCode(err), err)
			}
		})
	}
}

// An older hub answers without the field: the refusal line is unchanged.
func TestEscalateAuthorCLIOldHubLineHasNoNotifiedField(t *testing.T) {
	a, hub := escalateCLIFixture(t, "sonnet", "high", true)
	hub.result = EscalateAuthorResult{Code: "quota_refused", Reason: "every eligible account is measured exhausted"}
	err := a.escalateAuthorCmd(context.Background(), []string{"--task", "42", "--job", "job-a", "--pr", "mgh3326/panewire#77", "--round", "5", "--findings-file", writeFindings(t, `[]`)})
	if want := "quota_refused: every eligible account is measured exhausted"; err == nil || err.Error() != want {
		t.Fatalf("want %q, got %v", want, err)
	}
}

func TestEscalateAuthorCLIPendingHasDistinctStatus(t *testing.T) {
	a, hub := escalateCLIFixture(t, "sonnet", "high", true)
	hub.result = EscalateAuthorResult{Code: "pending", Reason: "retry"}
	err := a.escalateAuthorCmd(context.Background(), []string{"--task", "42", "--job", "job-a", "--pr", "mgh3326/panewire#77", "--round", "5", "--findings-file", writeFindings(t, `[]`)})
	if exitCode(err) != exitTimeout {
		t.Fatalf("pending exit=%d err=%v", exitCode(err), err)
	}
}

func TestLadderTaskBindingRetriesAndConfirmsRebind(t *testing.T) {
	bound := "old-job"
	calls := 0
	app := &App{
		TaskState: func(context.Context, string) (TaskStatus, error) { return TaskStatus{JobID: bound}, nil },
		LadderRebind: func(_ context.Context, task, parent, job, label string) error {
			calls++
			if task != "42" || parent != "old-job" || job != "new-job" || label != "worker" {
				t.Fatalf("unexpected rebind arguments")
			}
			bound = job
			return nil
		},
	}
	if err := app.ConfirmLadderTaskBinding(t.Context(), "42", "old-job", "new-job", "worker"); err != nil {
		t.Fatal(err)
	}
	if calls != 1 || bound != "new-job" {
		t.Fatalf("calls=%d binding=%s", calls, bound)
	}
	if err := app.ConfirmLadderTaskBinding(t.Context(), "42", "old-job", "new-job", "worker"); err != nil || calls != 1 {
		t.Fatalf("replay err=%v calls=%d", err, calls)
	}
}

func TestLadderEffortlessFamilyUsesEmptyEntryEffort(t *testing.T) {
	rows := []CatalogRow{{Profile: "next", Effort: "", Grade: "A", Gate: "default"}}
	pick, ok := ladderNextModel(rows, LadderPick{Profile: "first", Family: "example"}, LadderFamily{Models: []string{"first", "next"}}, "A")
	if !ok || pick.Profile != "next" || pick.Effort != "" {
		t.Fatalf("pick=%+v ok=%v", pick, ok)
	}
}

func TestEscalateAuthorConsultExcludesSuccessorFamily(t *testing.T) {
	a, hub := escalateCLIFixture(t, "fable", "high", true)
	hub.result = EscalateAuthorResult{Job: "job-a-l1", Rung: "codex-sol@high"}
	err := a.escalateAuthorCmd(t.Context(), []string{"--task", "42", "--job", "job-a", "--pr", "mgh3326/panewire#77", "--round", "5", "--findings-file", writeFindings(t, `[]`)})
	if err != nil {
		t.Fatal(err)
	}
	if hub.request.Profile != "codex-sol" {
		t.Fatalf("successor=%+v", hub.request)
	}
	consult, _, _ := strings.Cut(hub.request.ConsultSeat, "@")
	if consult == "" || a.Policy.Profiles[consult].Family == a.Policy.Profiles[hub.request.Profile].Family {
		t.Fatalf("consult=%q successor=%q", hub.request.ConsultSeat, hub.request.Profile)
	}
}

func TestEscalateAuthorReportsSelectionQuotaRefusalToHub(t *testing.T) {
	a, hub := escalateCLIFixture(t, "fable", "high", true)
	a.Quota.(*fakeQuota).GateDo = func(QuotaRequest) (string, error) { return "", fail(exitSeatRefused, "quota exhausted") }
	hub.result = EscalateAuthorResult{Code: "quota_refused", Reason: "selection refused"}
	err := a.escalateAuthorCmd(t.Context(), []string{"--task", "42", "--job", "job-a", "--pr", "mgh3326/panewire#77", "--round", "5", "--findings-file", writeFindings(t, `[]`)})
	if exitCode(err) != exitUsage || hub.calls != 1 || !hub.request.SelectionRefused {
		t.Fatalf("err=%v calls=%d request=%+v", err, hub.calls, hub.request)
	}
}

func TestEscalateAuthorLiveRecordCatalogOutageStillReachesHub(t *testing.T) {
	a, hub := escalateCLIFixture(t, "sonnet", "high", true)
	a.Quota.(*fakeQuota).CatalogErr = errors.New("catalog unavailable")
	hub.result = EscalateAuthorResult{Job: "job-a-l1", Rung: "sonnet@xhigh"}
	err := a.escalateAuthorCmd(t.Context(), []string{"--task", "42", "--job", "job-a", "--pr", "mgh3326/panewire#77", "--round", "5", "--findings-file", writeFindings(t, `[]`)})
	if err != nil || hub.calls != 1 {
		t.Fatalf("err=%v calls=%d", err, hub.calls)
	}
}
