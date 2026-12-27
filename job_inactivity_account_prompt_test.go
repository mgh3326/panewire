package panewire

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"
)

// The account look (job_inactivity_account_prompt.go, hk 10622) runs through
// the rig the other stall tests use: the pane is the one job-active runs on,
// owned by lane "owner", and the design lane is panewire-design.

const accountTestTask = `{"tasks":[{"priority":1,"expected":"4h","refs":{"job_id":"job-active"}}]}`

// plainAccountScreen is a Claude pane's screen with no account choice on it.
const plainAccountScreen = "⏺ Done.\n\n✻ Worked for 3s\n\n────────────────────────────────────────\n❯ \n────────────────────────────────────────\n  ⏵⏵ bypass permissions on (shift+tab to cycle)\n"

// accountTest is one scenario: a stall manager on the rig, the hk notes its
// examinations wrote, and the screen reads its scans made.
type accountTest struct {
	t     *testing.T
	rig   *roleStopRig
	m     *stallSafetyManager
	notes []string
	reads int
}

// newAccountTest builds the scenario. read answers each screen read. The pane
// is first seen idle at rig.now, when the caller starts its passes.
func newAccountTest(t *testing.T, read func(context.Context, string) (string, error)) *accountTest {
	t.Helper()
	rig := newRoleStopRig(t, "implementer", time.Hour, accountTestTask)
	stallSafetyWatcherJournal(t, rig)
	rig.observe("idle", 1, rig.now)
	a := &accountTest{t: t, rig: rig}
	rig.q.hk.note = func(_ context.Context, key, job, body string) error {
		a.notes = append(a.notes, key+" "+job+" "+body)
		return nil
	}
	m, err := newStallSafetyManager(rig.q, rig.manager, 30*time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	m.busy = func(context.Context, HubActiveJob, HerdrAgentState) (bool, error) { return false, nil }
	m.explain = func(context.Context, string) (string, error) { return `{"agent":"claude"}`, nil }
	m.read = func(ctx context.Context, pane string) (string, error) {
		a.reads++
		return read(ctx, pane)
	}
	a.m = m
	return a
}

// claudePane is the pane the rig's job runs on, as herdr reports it.
func claudePane(status string) HerdrAgentState {
	return HerdrAgentState{PaneID: "workspace:pane-1", WorkspaceID: "workspace", Label: "worker-synthetic", Status: status, Harness: "claude"}
}

func (a *accountTest) scan(at time.Time, agents ...HerdrAgentState) {
	a.t.Helper()
	if err := a.m.scan(context.Background(), agents, at); err != nil {
		a.t.Fatal(err)
	}
}

// accountEvents splits the lane events a scenario enqueued: the account notices
// (event ids starting stall-account) and everything else.
func accountEvents(events []hubScannedRelayEvent) (account, base []hubScannedRelayEvent) {
	for _, e := range events {
		if strings.HasPrefix(e.EventID, "stall-account") {
			account = append(account, e)
		} else {
			base = append(base, e)
		}
	}
	return account, base
}

// examinationDetails is the details JSON of each examination the scenario
// recorded, oldest first.
func examinationDetails(t *testing.T, a *accountTest) []string {
	t.Helper()
	rows, err := a.rig.store.db.Query(`SELECT details FROM stall_safety_examinations ORDER BY id`)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var out []string
	for rows.Next() {
		var details string
		if err := rows.Scan(&details); err != nil {
			t.Fatal(err)
		}
		out = append(out, details)
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	return out
}

func accountFixtureScreen(t *testing.T, name string) string {
	t.Helper()
	data, err := os.ReadFile(filepath.Join("internal", "claudeaccount", "testdata", name))
	if err != nil {
		t.Fatal(err)
	}
	return string(data)
}

func TestStallAccountPromptWaitsTwoMinutes(t *testing.T) {
	for _, name := range []string{"dialog.screen", "notice.screen"} {
		t.Run(name, func(t *testing.T) {
			screen := accountFixtureScreen(t, name)
			a := newAccountTest(t, func(context.Context, string) (string, error) { return screen, nil })
			pane := claudePane("idle")
			a.scan(a.rig.now, pane)
			a.scan(a.rig.now.Add(time.Minute), pane)
			if len(a.rig.owner) != 0 || a.reads != 0 {
				t.Fatalf("before two minutes: events=%+v reads=%d", a.rig.owner, a.reads)
			}
			a.scan(a.rig.now.Add(2*time.Minute), pane)
			account, base := accountEvents(a.rig.owner)
			if len(base) != 0 || len(account) != 2 || a.reads != 1 {
				t.Fatalf("at two minutes: account=%+v base=%+v reads=%d", account, base, a.reads)
			}
			design, info := account[0], account[1]
			if design.HubActiveJob.OwnerLane != "panewire-design" || design.NotifyType != "blocked" || !validLaneEventText(design.Text) {
				t.Fatalf("design notice=%+v", design)
			}
			if info.HubActiveJob.OwnerLane != "owner" || info.NotifyType != "info" || !strings.Contains(info.Text, "job-active") {
				t.Fatalf("owner notice=%+v", info)
			}
			for _, want := range []string{"job job-active pane workspace:pane-1 owner owner", "Claude login changed"} {
				if !strings.Contains(design.Text, want) {
					t.Fatalf("design text %q lacks %q", design.Text, want)
				}
			}
		})
	}
}

// The notices hold neither an email address nor a line of the screen they were
// read from.
func TestStallAccountPromptNoticeHoldsNoEmailOrScreen(t *testing.T) {
	screen := accountFixtureScreen(t, "dialog.screen")
	a := newAccountTest(t, func(context.Context, string) (string, error) { return screen, nil })
	pane := claudePane("idle")
	a.scan(a.rig.now, pane)
	a.scan(a.rig.now.Add(2*time.Minute), pane)
	account, _ := accountEvents(a.rig.owner)
	if len(account) != 2 {
		t.Fatalf("notices=%+v", account)
	}
	for _, e := range account {
		if !validLaneEventText(e.Text) {
			t.Fatalf("notice is not valid lane text: %q", e.Text)
		}
		for _, banned := range []string{"@", "example.com", "Logged in as", "Started as", "Exit Claude Code", "enter to confirm", "belongs to another account"} {
			if strings.Contains(e.Text, banned) {
				t.Fatalf("notice %q holds %q", e.Text, banned)
			}
		}
	}
}

// Three panes found in one pass give one design notice naming all three; a
// fourth found two minutes later gives one notice naming only it.
func TestStallAccountPromptNamesEachPaneOnce(t *testing.T) {
	screen := accountFixtureScreen(t, "dialog.screen")
	a := newAccountTest(t, func(context.Context, string) (string, error) { return screen, nil })
	owners := map[string]string{"workspace:pane-1": "owner-a", "workspace:pane-2": "owner-a", "workspace:pane-3": "owner-b", "workspace:pane-4": "owner-b"}
	a.m.lookup = func(_ context.Context, pane string) (HubActiveJob, bool, error) {
		return HubActiveJob{JobID: "job-" + strings.TrimPrefix(pane, "workspace:"), OwnerLane: owners[pane]}, true, nil
	}
	idle := func(pane string) HerdrAgentState {
		return HerdrAgentState{PaneID: pane, WorkspaceID: "workspace", Label: "worker-" + pane, Status: "idle", Harness: "claude"}
	}
	first := []HerdrAgentState{idle("workspace:pane-1"), idle("workspace:pane-2"), idle("workspace:pane-3")}
	a.scan(a.rig.now, first...)
	if len(a.rig.owner) != 0 {
		t.Fatalf("first pass: events=%+v", a.rig.owner)
	}
	// Pane 4 is first seen at the second pass, so its look is due two minutes later.
	later := append(append([]HerdrAgentState{}, first...), idle("workspace:pane-4"))
	a.scan(a.rig.now.Add(2*time.Minute), later...)
	account, _ := accountEvents(a.rig.owner)
	var design, info []hubScannedRelayEvent
	for _, e := range account {
		if e.HubActiveJob.OwnerLane == "panewire-design" {
			design = append(design, e)
		} else {
			info = append(info, e)
		}
	}
	if len(design) != 1 || len(info) != 2 {
		t.Fatalf("first pass: design=%d info=%d, want 1 and 2: %+v", len(design), len(info), account)
	}
	for _, p := range []string{"pane-1", "pane-2", "pane-3"} {
		if !strings.Contains(design[0].Text, "workspace:"+p) {
			t.Fatalf("design text %q lacks %s", design[0].Text, p)
		}
	}
	if strings.Contains(design[0].Text, "pane-4") {
		t.Fatalf("design text names a pane not found yet: %q", design[0].Text)
	}
	if info[0].HubActiveJob.OwnerLane == info[1].HubActiveJob.OwnerLane {
		t.Fatalf("owner infos share one lane: %+v", info)
	}
	a.scan(a.rig.now.Add(4*time.Minute), later...)
	account, _ = accountEvents(a.rig.owner)
	// The second pass adds one design notice and one owner line, for owner-b.
	if len(account) != 5 {
		t.Fatalf("after the later pane: notices=%+v", account)
	}
	second := account[3]
	if second.HubActiveJob.OwnerLane != "panewire-design" || !strings.Contains(second.Text, "workspace:pane-4") || strings.Contains(second.Text, "pane-1") {
		t.Fatalf("later design notice does not name only the new pane: %+v", second)
	}
	if second.EventID == design[0].EventID {
		t.Fatalf("the later notice reuses the first event id %q", second.EventID)
	}
}

// One idle episode is named once, also after the store is reopened; a pane that
// works and idles again is a new episode.
func TestStallAccountPromptNamesEpisodeOnce(t *testing.T) {
	screen := accountFixtureScreen(t, "notice.screen")
	a := newAccountTest(t, func(context.Context, string) (string, error) { return screen, nil })
	path := filepath.Join(t.TempDir(), "panewire.sqlite3")
	store, err := OpenStore(path)
	if err != nil {
		t.Fatal(err)
	}
	if a.m.state, err = newStallSafetyState(store); err != nil {
		t.Fatal(err)
	}
	pane := claudePane("idle")
	a.scan(a.rig.now, pane)
	a.scan(a.rig.now.Add(2*time.Minute), pane)
	if account, _ := accountEvents(a.rig.owner); len(account) != 2 {
		t.Fatalf("first episode: %+v", account)
	}
	a.scan(a.rig.now.Add(3*time.Minute), pane)
	a.scan(a.rig.now.Add(5*time.Minute), pane)
	if account, _ := accountEvents(a.rig.owner); len(account) != 2 || a.reads != 1 {
		t.Fatalf("same episode named again: %+v reads=%d", account, a.reads)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	store, err = OpenStore(path)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	if a.m.state, err = newStallSafetyState(store); err != nil {
		t.Fatal(err)
	}
	a.scan(a.rig.now.Add(6*time.Minute), pane)
	if account, _ := accountEvents(a.rig.owner); len(account) != 2 || a.reads != 1 {
		t.Fatalf("after reopen the episode was named again: %+v reads=%d", account, a.reads)
	}
	a.scan(a.rig.now.Add(10*time.Minute), claudePane("working"))
	a.scan(a.rig.now.Add(11*time.Minute), pane)
	a.scan(a.rig.now.Add(12*time.Minute), pane)
	if account, _ := accountEvents(a.rig.owner); len(account) != 2 {
		t.Fatalf("new episode named before its two minutes: %+v", account)
	}
	a.scan(a.rig.now.Add(13*time.Minute), pane)
	if account, _ := accountEvents(a.rig.owner); len(account) != 4 {
		t.Fatalf("new episode not named: %+v", account)
	}
}

// A pane in each state the scan skips is named when its screen shows the
// prompt. Without the prompt the same state gets no notice, and the same
// examinations and base events as with it.
func TestStallAccountPromptSkippedStates(t *testing.T) {
	cases := []struct {
		name  string
		setup func(a *accountTest, agent *HerdrAgentState)
	}{
		{"ready recorded", func(a *accountTest, _ *HerdrAgentState) {
			now := a.rig.now
			a.m.lastComplete = func(context.Context, string, string) (time.Time, bool, error) {
				return now.Add(-time.Minute), true, nil
			}
			a.m.lastDelivery = func(context.Context, HubActiveJob, string, bool) (time.Time, error) {
				return now.Add(-2 * time.Minute), nil
			}
		}},
		{"waiting on its own lane", func(a *accountTest, _ *HerdrAgentState) {
			now := a.rig.now
			a.m.lastAsk = func(context.Context, string, string) (time.Time, bool, error) {
				return now.Add(-time.Minute), true, nil
			}
		}},
		{"pushed since its order", func(a *accountTest, agent *HerdrAgentState) {
			completedNewOrder(a, agent, true, false)
		}},
		{"terminal task", func(a *accountTest, agent *HerdrAgentState) {
			completedNewOrder(a, agent, false, true)
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			with := runAccountSkipped(t, tc.setup, accountFixtureScreen(t, "dialog.screen"))
			without := runAccountSkipped(t, tc.setup, plainAccountScreen)
			accountWith, baseWith := accountEvents(with.rig.owner)
			accountWithout, baseWithout := accountEvents(without.rig.owner)
			if len(accountWith) != 2 {
				t.Fatalf("prompt not named: %+v", accountWith)
			}
			if len(accountWithout) != 0 {
				t.Fatalf("no prompt, yet named: %+v", accountWithout)
			}
			if len(baseWith) != len(baseWithout) || len(with.notes) != len(without.notes) {
				t.Fatalf("base outcome differs: events %d vs %d, examinations %d vs %d", len(baseWith), len(baseWithout), len(with.notes), len(without.notes))
			}
		})
	}
}

// runAccountSkipped runs the passes of one skipped-state pane: first sight, the
// two-minute look, the examination's passes.
func runAccountSkipped(t *testing.T, setup func(*accountTest, *HerdrAgentState), screen string) *accountTest {
	t.Helper()
	a := newAccountTest(t, func(context.Context, string) (string, error) { return screen, nil })
	agent := claudePane("idle")
	setup(a, &agent)
	for _, after := range []time.Duration{0, 2 * time.Minute, 3 * time.Minute, 31 * time.Minute, 32 * time.Minute} {
		a.scan(a.rig.now.Add(after), agent)
	}
	return a
}

// completedNewOrder makes the pane's job a completed job that got a new order:
// it completed three minutes ago and was ordered again two minutes ago. Its task
// is open, or terminal when terminal is set. When pushed is set the worktree's
// HEAD is its upstream and committed after the order, so the pushed-order skip
// applies.
func completedNewOrder(a *accountTest, agent *HerdrAgentState, pushed, terminal bool) {
	now := a.rig.now
	agent.CWD = a.t.TempDir()
	a.m.lookup = func(context.Context, string) (HubActiveJob, bool, error) { return HubActiveJob{}, false, nil }
	a.m.completedJob = func(context.Context, string) (HubActiveJob, bool, error) {
		return HubActiveJob{JobID: "job-done", OwnerLane: "owner"}, true, nil
	}
	a.m.lastComplete = func(context.Context, string, string) (time.Time, bool, error) {
		return now.Add(-3 * time.Minute), true, nil
	}
	a.m.lastDelivery = func(context.Context, HubActiveJob, string, bool) (time.Time, error) {
		return now.Add(-2 * time.Minute), nil
	}
	a.m.hkJob = func(context.Context, string) (map[string]any, error) {
		return map[string]any{"task_id": "42"}, nil
	}
	state := `{"state":"developing","refs":{"job_id":"job-done"}}`
	if terminal {
		state = `{"state":"done","refs":{"job_id":"job-done"}}`
	}
	a.m.hkTask = func(context.Context, string) ([]byte, error) { return []byte(state), nil }
	a.m.gitRead = func(_ context.Context, _ string, args ...string) ([]byte, error) {
		if len(args) == 0 {
			return nil, errors.New("no git arguments")
		}
		switch {
		case args[0] == "log":
			return []byte(strconv.FormatInt(now.Unix(), 10) + "\n"), nil
		case pushed && args[0] == "rev-parse":
			return []byte("abc1234\n"), nil
		}
		return nil, errors.New("no git in this scenario")
	}
}

// A Claude pane without the prompt, and a pane of another harness, get no
// notice; their examination record and time are the base's. A non-Claude pane is
// not read early.
func TestStallAccountPromptLeavesOtherPanesAlone(t *testing.T) {
	t.Run("claude without the prompt", func(t *testing.T) {
		a := newAccountTest(t, func(context.Context, string) (string, error) { return plainAccountScreen, nil })
		pane := claudePane("idle")
		for _, after := range []time.Duration{0, 2 * time.Minute, 3 * time.Minute, 31 * time.Minute} {
			a.scan(a.rig.now.Add(after), pane)
		}
		if account, _ := accountEvents(a.rig.owner); len(account) != 0 {
			t.Fatalf("notices without the prompt: %+v", account)
		}
		if details := examinationDetails(t, a); len(a.notes) != 1 || len(details) != 1 || strings.Contains(details[0], "account_prompt") {
			t.Fatalf("examination record changed: notes=%v details=%v", a.notes, details)
		}
		if a.reads != 2 {
			t.Fatalf("reads=%d, want the early read and the examination's", a.reads)
		}
	})
	t.Run("another harness", func(t *testing.T) {
		screen := accountFixtureScreen(t, "dialog.screen")
		a := newAccountTest(t, func(context.Context, string) (string, error) { return screen, nil })
		codex := claudePane("idle")
		codex.Harness = "codex"
		a.scan(a.rig.now, codex)
		a.scan(a.rig.now.Add(2*time.Minute), codex)
		a.scan(a.rig.now.Add(3*time.Minute), codex)
		if a.reads != 0 || len(a.rig.owner) != 0 {
			t.Fatalf("non-Claude pane read early or noticed: reads=%d events=%+v", a.reads, a.rig.owner)
		}
		a.scan(a.rig.now.Add(31*time.Minute), codex)
		details := examinationDetails(t, a)
		if account, _ := accountEvents(a.rig.owner); len(account) != 0 || len(a.notes) != 1 || len(details) != 1 || strings.Contains(details[0], "account_prompt") {
			t.Fatalf("examination of another harness changed: account=%+v notes=%v details=%v", account, a.notes, details)
		}
		if a.reads != 1 {
			t.Fatalf("reads=%d, want only the examination's", a.reads)
		}
	})
}

// A failed early read is tried again at the next pass, at most three times per
// episode, and then left to the 30-minute examination.
func TestStallAccountPromptReadFailuresAreBounded(t *testing.T) {
	a := newAccountTest(t, func(context.Context, string) (string, error) { return "", errors.New("herdr read refused") })
	pane := claudePane("idle")
	for _, after := range []time.Duration{0, 2 * time.Minute, 3 * time.Minute, 4 * time.Minute, 5 * time.Minute, 6 * time.Minute} {
		a.scan(a.rig.now.Add(after), pane)
	}
	if a.reads != stallAccountLookReads {
		t.Fatalf("early reads=%d, want %d", a.reads, stallAccountLookReads)
	}
	if len(a.rig.owner) != 0 {
		t.Fatalf("events after failed reads: %+v", a.rig.owner)
	}
}

// The 30-minute examination's notice starts with the cause when its screen shows
// the account choice; otherwise its text is the base's.
func TestStallAccountPromptExaminationNamesTheCause(t *testing.T) {
	for _, tc := range []struct {
		name, screen, prefix string
	}{
		{"prompt", accountFixtureScreen(t, "dialog.screen"), stallAccountCause + "[stall] job job-active pane workspace:pane-1 owner owner idle 31 min"},
		{"no prompt", plainAccountScreen, "[stall] job job-active pane workspace:pane-1 owner owner idle 31 min"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			a := newAccountTest(t, func(context.Context, string) (string, error) { return tc.screen, nil })
			pane := claudePane("idle")
			for _, after := range []time.Duration{0, 2 * time.Minute, 3 * time.Minute, 31 * time.Minute, 32 * time.Minute} {
				a.scan(a.rig.now.Add(after), pane)
			}
			var examined []hubScannedRelayEvent
			for _, e := range a.rig.owner {
				if strings.HasPrefix(e.EventID, "stall:") {
					examined = append(examined, e)
				}
			}
			if len(examined) != 1 || !strings.HasPrefix(examined[0].Text, tc.prefix) {
				t.Fatalf("examination notice=%+v, want prefix %q", examined, tc.prefix)
			}
			details := examinationDetails(t, a)
			if len(details) != 1 {
				t.Fatalf("examination records=%v", details)
			}
			if got := strings.Contains(details[0], `"account_prompt":true`); got != (tc.name == "prompt") {
				t.Fatalf("examination record account_prompt=%t: %s", got, details[0])
			}
		})
	}
}

// A pass that fails after its notice was recorded leaves the panes unmarked;
// the next pass finds the same panes and writes the same records. That retry
// must not fail the pass, or the stall delivery behind it stops.
func TestStallAccountPromptRetriedNoticeIsIdempotent(t *testing.T) {
	screen := accountFixtureScreen(t, "dialog.screen")
	a := newAccountTest(t, func(context.Context, string) (string, error) { return screen, nil })
	pane := claudePane("idle")
	a.scan(a.rig.now, pane)
	a.scan(a.rig.now.Add(2*time.Minute), pane)
	if account, _ := accountEvents(a.rig.owner); len(account) != 2 {
		t.Fatalf("first notice: %+v", account)
	}
	// Simulate the failed pass: the panes were recorded but never marked named.
	if _, err := a.rig.store.db.Exec(`UPDATE stall_account_looks SET named=0,done=0`); err != nil {
		t.Fatal(err)
	}
	a.scan(a.rig.now.Add(3*time.Minute), pane)
}

// accountPaneNames is the panes a notice text names, in order.
func accountPaneNames(text string) []string {
	body := text[strings.LastIndex(text, ": ")+2:]
	var names []string
	for _, item := range strings.Split(body, "; ") {
		fields := strings.Fields(item)
		for i, f := range fields {
			if f == "pane" && i+1 < len(fields) {
				names = append(names, fields[i+1])
			}
		}
	}
	return names
}

// A finished pane whose job has no newer order is still looked at: its pane
// can sit at the account choice. Without the prompt it gets no notice.
func TestStallAccountPromptFinishedPaneWithoutNewOrder(t *testing.T) {
	for _, tc := range []struct {
		name, screen string
		want         int
	}{
		{"prompt", accountFixtureScreen(t, "dialog.screen"), 2},
		{"no prompt", plainAccountScreen, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			a := newAccountTest(t, func(context.Context, string) (string, error) { return tc.screen, nil })
			now := a.rig.now
			a.m.lookup = func(context.Context, string) (HubActiveJob, bool, error) { return HubActiveJob{}, false, nil }
			a.m.completedJob = func(context.Context, string) (HubActiveJob, bool, error) {
				return HubActiveJob{JobID: "job-done", OwnerLane: "owner"}, true, nil
			}
			a.m.lastComplete = func(context.Context, string, string) (time.Time, bool, error) {
				return now.Add(-time.Minute), true, nil
			}
			a.m.lastDelivery = func(context.Context, HubActiveJob, string, bool) (time.Time, error) {
				return now.Add(-2 * time.Minute), nil
			}
			pane := claudePane("idle")
			a.scan(now, pane)
			a.scan(now.Add(2*time.Minute), pane)
			a.scan(now.Add(3*time.Minute), pane)
			if account, _ := accountEvents(a.rig.owner); len(account) != tc.want {
				t.Fatalf("notices=%+v, want %d", account, tc.want)
			}
		})
	}
}

// Sixty panes found in one pass are named in events that each fit the typed
// line: every pane is named, none is cut off a text.
func TestStallAccountPromptLongPassNamesEveryPane(t *testing.T) {
	screen := accountFixtureScreen(t, "dialog.screen")
	a := newAccountTest(t, func(context.Context, string) (string, error) { return screen, nil })
	const panes = 60
	var agents []HerdrAgentState
	for i := 1; i <= panes; i++ {
		pane := "workspace:pane-" + strconv.Itoa(i)
		agents = append(agents, HerdrAgentState{PaneID: pane, WorkspaceID: "workspace", Label: "worker-" + pane, Status: "idle", Harness: "claude"})
	}
	a.m.lookup = func(_ context.Context, pane string) (HubActiveJob, bool, error) {
		return HubActiveJob{JobID: "job-" + strings.TrimPrefix(pane, "workspace:"), OwnerLane: "owner-a"}, true, nil
	}
	a.scan(a.rig.now, agents...)
	a.scan(a.rig.now.Add(2*time.Minute), agents...)
	seen := map[string]int{}
	designEvents := 0
	for _, e := range a.rig.owner {
		if !strings.HasPrefix(e.EventID, "stall-account") {
			continue
		}
		if len(e.Text) > laneEventTextLimit {
			t.Fatalf("notice of %d bytes is over the typed line: %q", len(e.Text), e.Text[:80])
		}
		if e.HubActiveJob.OwnerLane == "panewire-design" {
			designEvents++
			for _, name := range accountPaneNames(e.Text) {
				seen[name]++
			}
		}
	}
	if designEvents < 2 {
		t.Fatalf("design events=%d, want the panes split over several", designEvents)
	}
	for i := 1; i <= panes; i++ {
		name := "workspace:pane-" + strconv.Itoa(i)
		if seen[name] != 1 {
			t.Fatalf("%s named %d times across the design notices", name, seen[name])
		}
	}
}

// An owner's info line carries a job's notice only when every pane on it belongs
// to that job; the hub applies one job's owner-notify mode to the whole line.
func TestStallAccountPromptInfoCarriesOneJobsNotice(t *testing.T) {
	screen := accountFixtureScreen(t, "dialog.screen")
	a := newAccountTest(t, func(context.Context, string) (string, error) { return screen, nil })
	jobs := map[string]struct{ job, owner string }{
		"workspace:pane-1": {"job-1", "owner-a"},
		"workspace:pane-2": {"job-2", "owner-a"},
		"workspace:pane-3": {"job-3", "owner-b"},
	}
	a.m.lookup = func(_ context.Context, pane string) (HubActiveJob, bool, error) {
		j := jobs[pane]
		return HubActiveJob{JobID: j.job, OwnerLane: j.owner}, true, nil
	}
	var agents []HerdrAgentState
	for _, pane := range []string{"workspace:pane-1", "workspace:pane-2", "workspace:pane-3"} {
		agents = append(agents, HerdrAgentState{PaneID: pane, WorkspaceID: "workspace", Label: "worker-" + pane, Status: "idle", Harness: "claude"})
	}
	a.scan(a.rig.now, agents...)
	a.scan(a.rig.now.Add(2*time.Minute), agents...)
	for _, e := range a.rig.owner {
		if !strings.HasPrefix(e.EventID, "stall-account-info") {
			continue
		}
		switch e.HubActiveJob.OwnerLane {
		case "owner-a":
			if e.Notice != nil {
				t.Fatalf("two jobs on one info line carry notice %+v", e.Notice)
			}
		case "owner-b":
			if e.Notice == nil || e.Notice.Job != "job-3" || e.Notice.Cause != stallAccountOwnerCause {
				t.Fatalf("one job's line carries notice %+v", e.Notice)
			}
		}
	}
}

// A pane that works briefly between two scans and returns to idle is a new
// episode. The confirmed working event (markWorking, the daemon's path) must
// clear the account look too, or the old named row hides the new episode's
// notice. The scan never samples the working state in this test.
func TestStallAccountPromptBriefWorkingStartsNewEpisode(t *testing.T) {
	screen := accountFixtureScreen(t, "notice.screen")
	a := newAccountTest(t, func(context.Context, string) (string, error) { return screen, nil })
	pane := claudePane("idle")
	a.scan(a.rig.now, pane)
	a.scan(a.rig.now.Add(2*time.Minute), pane)
	first, _ := accountEvents(a.rig.owner)
	if len(first) != 2 {
		t.Fatalf("first episode: %+v", first)
	}
	if err := a.m.state.markWorking(context.Background(), pane.PaneID); err != nil {
		t.Fatal(err)
	}
	a.scan(a.rig.now.Add(3*time.Minute), pane)
	a.scan(a.rig.now.Add(5*time.Minute), pane)
	if account, _ := accountEvents(a.rig.owner); len(account) != 4 {
		t.Fatalf("new episode after a brief working event not named: %+v", account)
	}
}
