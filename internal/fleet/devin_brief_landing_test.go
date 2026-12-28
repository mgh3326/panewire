package fleet

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// The two Devin screens of hk 11229 (the 15-minute and the 20-second free
// limit), with the user name, host paths and job names replaced by neutral
// ones of the same length so the wraps stay.
const (
	devinBrief15m = "Your brief is the file /Users/owner/work/scratch-box/jobs/job-00-0123456789abcdef/brief-delivered.md (7615 bytes, sha256 d8ef63884e2e). Read the whole file now, then follow it exactly; it is your only instruction."
	devinBrief20s = "Your brief is the file /Users/owner/work/scratch-box/jobs/job-0000-0123456789abcdef/brief-delivered.md (8006 bytes, sha256 7f265e46a779). Read the whole file now, then follow it exactly; it is your only instruction."
)

func devinFixture(t *testing.T, name string) string {
	t.Helper()
	b, err := os.ReadFile("testdata/" + name)
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}

// devinLimitApp is a Devin pane that is idle, whose screen shows screen once
// the brief is sent; before the send it shows an empty composer.
func devinLimitApp(t *testing.T, screen string) (*App, *deliveryWaitFake) {
	t.Helper()
	var f *deliveryWaitFake
	a, fake := waitDeliveryApp(t, func(d time.Duration) Result { f.now = f.now.Add(d); return waitTimeout() })
	f = fake
	f.screen = screen
	return a, f
}

// A limit on the first prompt lands the brief (hk 11229): the spawn takes it
// with no Return sent, and the stop is then the quota-stop path's to handle.
func TestDeliverDevinFreeLimitLandsBrief(t *testing.T) {
	for _, tc := range []struct{ name, file, brief string }{
		{"15m", "devin_free_limit_15m.txt", devinBrief15m},
		{"20s", "devin_free_limit_20s.txt", devinBrief20s},
	} {
		t.Run(tc.name, func(t *testing.T) {
			a, f := devinLimitApp(t, devinFixture(t, tc.file))
			if err := a.deliver(t.Context(), "devin", "w:p1", tc.brief); err != nil {
				t.Fatalf("deliver: %v", err)
			}
			if !f.submitted || len(f.returns) != 0 {
				t.Fatalf("submitted=%v returns=%v", f.submitted, f.returns)
			}
		})
	}
}

// Each refusal below keeps the base result: exit 76, as the base gives it.
func TestDeliverDevinFreeLimitRefusals(t *testing.T) {
	banner := func(s string) string {
		var keep []string
		for _, line := range strings.Split(s, "\n") {
			if strings.Contains(line, "Free limit reached") || strings.Contains(line, "Reached free model rate limit") || strings.Contains(line, "reset in ") {
				continue
			}
			keep = append(keep, line)
		}
		return strings.Join(keep, "\n")
	}
	for _, tc := range []struct {
		name, kind, brief string
		screen            func(string) string
		prepare           func(*deliveryWaitFake)
	}{
		{name: "no banner", kind: "devin", brief: devinBrief15m, screen: banner},
		{name: "other turn text", kind: "devin", brief: devinBrief15m, screen: func(s string) string {
			return strings.Replace(s, "Your brief is the file", "Another message is the file", 1)
		}},
		{name: "later turn under the brief turn", kind: "devin", brief: devinBrief15m, screen: func(s string) string {
			return strings.Replace(s, " ▲ Free limit reached", "┃ Another message 07:35\n\n ▲ Free limit reached", 1)
		}},
		{name: "omp kind", kind: "omp", brief: devinBrief15m},
		{name: "turn already on the screen before the send", kind: "devin", brief: devinBrief15m, prepare: func(f *deliveryWaitFake) {
			f.submitted = true
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			screen := devinFixture(t, "devin_free_limit_15m.txt")
			if tc.screen != nil {
				screen = tc.screen(screen)
			}
			a, f := devinLimitApp(t, screen)
			if tc.prepare != nil {
				tc.prepare(f)
			}
			err := a.deliver(t.Context(), tc.kind, "w:p1", tc.brief)
			if code(err) != exitSubmitUnconfirmed {
				t.Fatalf("err=%v returns=%v", err, f.returns)
			}
		})
	}
}

// A blocked pane is waiting on a dialog: the same screen never lands there,
// and it gets no Return.
func TestDeliverDevinFreeLimitBlockedPaneRefused(t *testing.T) {
	a, f := devinLimitApp(t, devinFixture(t, "devin_free_limit_15m.txt"))
	f.status = "blocked"
	base := a.Runner.(*fakeRunner).Do
	a.Runner.(*fakeRunner).Do = func(c Command) Result {
		if !f.submitted && len(c.Args) > 1 && c.Args[1] == "list" {
			return Result{Out: `{"agents":[{"pane_id":"w:p1","agent_status":"idle"}]}`}
		}
		return base(c)
	}
	err := a.deliver(t.Context(), "devin", "w:p1", devinBrief15m)
	if code(err) != exitSubmitUnconfirmed || len(f.returns) != 0 {
		t.Fatalf("err=%v returns=%v", err, f.returns)
	}
}

// Spawn level (hk 11229): a devin pane whose first prompt meets the free limit
// lands the brief, so the spawn writes its job.spawned receipt instead of
// ending rc 76. The screen echoes the pointer the spawn actually sent, above the
// fixture's banner, so the turn text matches the brief.
func TestSpawnLandsDevinFreeLimitBrief(t *testing.T) {
	a := testApp(t)
	cwd := filepath.Join(a.Home, "tree")
	if e := os.MkdirAll(cwd, 0o700); e != nil {
		t.Fatal(e)
	}
	prompt := filepath.Join(a.Home, "brief")
	if e := os.WriteFile(prompt, []byte(strings.Repeat("Please implement and verify the requested change.\n", 20)), 0o600); e != nil {
		t.Fatal(e)
	}
	// The workspace trust store is read from XDG_DATA_HOME: keep it in the test home.
	trust := filepath.Join(a.Home, ".local", "share", "devin", "cli")
	t.Setenv("XDG_DATA_HOME", filepath.Join(a.Home, ".local", "share"))
	if e := os.MkdirAll(trust, 0o700); e != nil {
		t.Fatal(e)
	}
	if e := os.WriteFile(filepath.Join(trust, "trusted_workspaces.json"), []byte(`{"trusted_paths":[]}`), 0o600); e != nil {
		t.Fatal(e)
	}
	s := Spawn{CWD: cwd, Profile: "devin-swe21-medium", Prompt: prompt, Workspace: "workspace", Label: "worker-a", Job: "job-a", T: "T1", Task: "42", Role: "implementer", Host: "local", OverrideReason: "fixture", Containment: "hk:12"}
	q := &fakeQuota{LaunchValue: Launch{Profile: "devin-swe21-medium", ModelID: "swe-2-1-medium", Effort: "medium", Grade: "A", Gate: "default"}}
	q.GateDo = func(QuotaRequest) (string, error) { return "pool=devin-free profile=devin-swe21-medium\n", nil }
	a.Quota = q
	useFakeHK(t).SetTask("42", `{"id":42,"title":"implement (grade B, T1)","state":"ready","refs":{}}`).Handle(hkClaimAnswer)

	// The banner block and the composer are the fixture's own rows (line 15 on).
	fixture := strings.Split(devinFixture(t, "devin_free_limit_15m.txt"), "\n")
	head, tail := strings.Join(fixture[:12], "\n"), strings.Join(fixture[14:], "\n")
	idle := "❭ Ask Devin to build features, fix bugs, or work on your code\n"
	launched, prompted, returns := false, false, 0
	token, pointer := "", ""
	f := &fakeRunner{}
	f.Do = func(c Command) Result {
		args := strings.Join(c.Args, " ")
		switch {
		case strings.HasPrefix(args, "tab create"):
			return Result{Out: `{"result":{"type":"tab_created","tab":{"tab_id":"w:t1"},"root_pane":{"pane_id":"w:p1"}}}`}
		case strings.HasPrefix(args, "pane process-info"):
			if !launched {
				return Result{Out: `{"result":{"process_info":{"shell_pid":1,"foreground_processes":[{"pid":1,"argv0":"zsh"}]}}}`}
			}
			return Result{Out: `{"result":{"process_info":{"shell_pid":1,"foreground_processes":[{"pid":2,"argv0":"devin"}]}}}`}
		case strings.HasPrefix(args, "pane run"):
			if len(c.Args) > 3 && c.Args[3] == "devin" {
				launched = true
				return Result{}
			}
			token = c.Args[len(c.Args)-1]
			return Result{}
		case strings.HasPrefix(args, "agent explain"):
			return Result{Out: `{"result":{"welcome_prompt_footer":true}}`}
		case strings.HasPrefix(args, "agent prompt"):
			prompted = true
			pointer = c.Args[len(c.Args)-1]
			return Result{}
		case strings.Contains(args, "send-keys"):
			returns++
			return Result{}
		case strings.HasPrefix(args, "agent list"):
			return Result{Out: fmt.Sprintf(`{"result":{"agents":[{"pane_id":"w:p1","tab_id":"w:t1","name":"worker-a","agent":"devin","agent_status":"idle","cwd":%q,"state_change_seq":1}]}}`, cwd)}
		case strings.HasPrefix(args, "pane read"), strings.HasPrefix(args, "agent read"):
			switch {
			case !launched:
				return Result{Out: token + "\n"}
			case !prompted:
				return Result{Out: idle}
			}
			return Result{Out: head + "\n┃ " + pointer + "  07:34\n" + tail}
		}
		return Result{}
	}
	a.Runner = f
	if e := a.Spawn(context.Background(), s); e != nil {
		t.Fatalf("spawn: %v", e)
	}
	if returns != 0 {
		t.Fatalf("returns=%d, want none for a landed brief", returns)
	}
	var spawned bool
	for _, ev := range mustEvents(t, a, s.Job) {
		spawned = spawned || ev.Kind == "job.spawned"
	}
	if !spawned {
		t.Fatal("no job.spawned receipt")
	}
}
