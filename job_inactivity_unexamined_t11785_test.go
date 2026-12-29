package panewire

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/mgh3326/panewire/internal/quotastop"
)

const stallProcPane = "workspace:pane-1"

// stallFakeProc is one process of a fake pane: after is its start measured from the
// agent process's start.
type stallFakeProc struct {
	pid        int
	name       string
	argv       []string
	after      time.Duration
	unreadable bool
}

func stallFakeAgent() stallFakeProc { return stallFakeProc{pid: 100, name: "claude"} }

// stallProcRig runs the manager's own busy read against a fake herdr and a fake
// ps, so the pane's processes and their start times are what a test says.
type stallProcRig struct {
	*roleStopRig
	t        *testing.T
	m        *stallSafetyManager
	dir      string
	logs     bytes.Buffer
	started  time.Time
	agent    HerdrAgentState
	examined int
}

func newStallProcRig(t *testing.T) *stallProcRig {
	t.Helper()
	rig := newRoleStopRig(t, "implementer", time.Hour, `{"tasks":[{"priority":1,"expected":"4h","refs":{"job_id":"job-active"}}]}`)
	stallSafetyWatcherJournal(t, rig)
	r := &stallProcRig{roleStopRig: rig, t: t, dir: t.TempDir(), started: time.Now().UTC().Add(-2 * time.Hour).Truncate(time.Second),
		agent: HerdrAgentState{PaneID: stallProcPane, WorkspaceID: "workspace", Label: "worker-synthetic", Status: "idle", Harness: "claude"}}
	installFakeHerdr(t, r.dir, "#!/bin/sh\ncat \""+r.dir+"/pinfo-$4.json\"\n")
	// The fake ps fails for a pane whose pid list names a pid in ps.fail.
	ps := "#!/bin/sh\necho \"$*\" >>\"" + r.dir + "/ps.calls\"\n" +
		"if [ -f \"" + r.dir + "/ps.fail\" ]; then case \",$4,\" in *,\"$(cat \"" + r.dir + "/ps.fail\")\",*) exit 1;; esac; fi\n" +
		"cat \"" + r.dir + "/ps.txt\"\n"
	if err := os.WriteFile(filepath.Join(r.dir, "ps"), []byte(ps), 0700); err != nil {
		t.Fatal(err)
	}
	rig.q.hk.note = func(context.Context, string, string, string) error { return nil }
	r.restart()
	rig.observe("idle", 1, rig.now)
	r.processes(stallFakeAgent())
	return r
}

// restart builds a new manager over the same store, as a node restart does.
func (r *stallProcRig) restart() {
	r.t.Helper()
	m, err := newStallSafetyManager(r.q, r.manager, 30*time.Minute)
	if err != nil {
		r.t.Fatal(err)
	}
	m.logger = slog.New(slog.NewTextHandler(&r.logs, nil))
	m.read = func(context.Context, string) (string, error) { return "idle screen", nil }
	m.explain = func(context.Context, string) (string, error) { return `{"agent":"claude"}`, nil }
	m.detect = func(context.Context, string, HerdrAgentState, string, string, time.Time) (quotastop.Stop, bool) {
		r.examined++
		return quotastop.Stop{}, false
	}
	r.m = m
}

// processes sets the pane's foreground processes and their start times.
func (r *stallProcRig) processes(procs ...stallFakeProc) {
	r.t.Helper()
	r.paneProcesses(stallProcPane, procs...)
	r.startTimes(procs...)
}

func (r *stallProcRig) paneProcesses(pane string, procs ...stallFakeProc) {
	r.t.Helper()
	rows := []map[string]any{}
	for _, p := range procs {
		rows = append(rows, map[string]any{"pid": p.pid, "name": p.name, "argv": p.argv})
	}
	body, err := json.Marshal(map[string]any{"process_info": map[string]any{"shell_pid": 1, "foreground_processes": rows}})
	if err != nil {
		r.t.Fatal(err)
	}
	r.write("pinfo-"+pane+".json", string(body))
}

func (r *stallProcRig) startTimes(procs ...stallFakeProc) {
	r.t.Helper()
	var out strings.Builder
	for _, p := range procs {
		if !p.unreadable {
			fmt.Fprintf(&out, "%5d %s    \n", p.pid, r.started.Add(p.after).Format("Mon Jan _2 15:04:05 2006"))
		}
	}
	r.write("ps.txt", out.String())
}

func (r *stallProcRig) write(name, body string) {
	r.t.Helper()
	if err := os.WriteFile(filepath.Join(r.dir, name), []byte(body), 0600); err != nil {
		r.t.Fatal(err)
	}
}

// pass scans once, at the given time after the rig's first pass.
func (r *stallProcRig) pass(at time.Duration) {
	r.t.Helper()
	if err := r.m.scan(context.Background(), []HerdrAgentState{r.agent}, r.now.Add(at)); err != nil {
		r.t.Fatal(err)
	}
}

func (r *stallProcRig) passes(at ...time.Duration) {
	r.t.Helper()
	for _, offset := range at {
		r.pass(offset)
	}
}

func (r *stallProcRig) wantExamined(want int, when string) {
	r.t.Helper()
	if r.examined != want {
		r.t.Fatalf("%s: examined %d times, want %d\n%s", when, r.examined, want, r.logs.String())
	}
}

func (r *stallProcRig) unexamined() []string {
	var lines []string
	for _, line := range strings.Split(r.logs.String(), "\n") {
		if strings.Contains(line, "stall safety left pane unexamined") {
			lines = append(lines, line)
		}
	}
	return lines
}

func TestStallSessionHelpersAreNotCommands(t *testing.T) {
	for name, helpers := range map[string][]stallFakeProc{
		"one helper":               {{pid: 200, name: "python3.13", after: 5 * time.Second}},
		"two helpers":              {{pid: 200, name: "node", after: 5 * time.Second}, {pid: 201, name: "python3.14", after: 5 * time.Second}},
		"helper at sixty seconds":  {{pid: 200, name: "python3.13", after: time.Minute}},
		"helper before the agent":  {{pid: 200, name: "python3.13", after: -5 * time.Second}},
		"helper beside subprocess": {{pid: 200, name: "node", after: 5 * time.Second}, {pid: 201, name: "claude", after: 20 * time.Minute}},
	} {
		t.Run(name, func(t *testing.T) {
			r := newStallProcRig(t)
			r.processes(append([]stallFakeProc{stallFakeAgent()}, helpers...)...)
			r.passes(0, 31*time.Minute, 32*time.Minute)
			r.wantExamined(1, "idle past the limit")
			if lines := r.unexamined(); len(lines) != 0 {
				t.Fatalf("examined pane logged a skip: %v", lines)
			}
		})
	}
}

func TestStallLateProcessIsACommand(t *testing.T) {
	late := stallFakeProc{pid: 200, name: "xcodebuild", after: 61 * time.Second}
	for name, procs := range map[string][]stallFakeProc{
		"started 61s after the agent": {stallFakeAgent(), late},
		"helper start unreadable":     {stallFakeAgent(), {pid: 200, name: "node", after: 5 * time.Second, unreadable: true}},
		"agent start unreadable":      {{pid: 100, name: "claude", unreadable: true}, {pid: 200, name: "node", after: 5 * time.Second}},
		"pid reused after listing":    {stallFakeAgent(), {pid: 200, name: "node", after: 4 * time.Hour}},
		"no agent process listed":     {{pid: 200, name: "node", after: 5 * time.Second}},
	} {
		t.Run(name, func(t *testing.T) {
			r := newStallProcRig(t)
			r.processes(procs...)
			r.passes(0, 31*time.Minute, 40*time.Minute)
			r.wantExamined(0, "with a command")
			// The command restarted the clock at every pass, so it runs from the
			// last one.
			r.processes(stallFakeAgent())
			r.passes(41*time.Minute, 69*time.Minute)
			r.wantExamined(0, "within the limit of the command's end")
			r.pass(71 * time.Minute)
			r.wantExamined(1, "past the limit of the command's end")
		})
	}
}

func TestStallCommandStopsCountingAfterSixHours(t *testing.T) {
	late := stallFakeProc{pid: 200, name: "server", after: time.Hour}
	other := stallFakeProc{pid: 201, name: "server", after: time.Hour}

	t.Run("same process is examined once", func(t *testing.T) {
		r := newStallProcRig(t)
		r.processes(stallFakeAgent(), late)
		r.passes(0, 31*time.Minute, 5*time.Hour, 6*time.Hour-time.Minute)
		r.wantExamined(0, "before six hours")
		r.pass(6 * time.Hour)
		r.wantExamined(1, "at six hours")
		r.passes(6*time.Hour+time.Minute, 7*time.Hour)
		r.wantExamined(1, "after six hours")
	})
	t.Run("replaced process starts again", func(t *testing.T) {
		r := newStallProcRig(t)
		r.processes(stallFakeAgent(), late)
		r.passes(0, 31*time.Minute, 5*time.Hour-time.Minute)
		r.processes(stallFakeAgent(), other)
		r.passes(5*time.Hour, 6*time.Hour, 11*time.Hour-time.Minute)
		r.wantExamined(0, "the new process is younger than six hours")
		r.pass(11 * time.Hour)
		r.wantExamined(1, "the new process is six hours old")
	})
	t.Run("reused pid starts again", func(t *testing.T) {
		r := newStallProcRig(t)
		r.processes(stallFakeAgent(), late)
		r.passes(0, 31*time.Minute)
		r.processes(stallFakeAgent(), stallFakeProc{pid: 200, name: "server", after: time.Hour + 10*time.Second})
		r.passes(5*time.Hour, 6*time.Hour)
		r.wantExamined(0, "same pid with another start")
	})
	t.Run("a second process starts again", func(t *testing.T) {
		r := newStallProcRig(t)
		r.processes(stallFakeAgent(), late)
		r.passes(0, 31*time.Minute)
		r.processes(stallFakeAgent(), late, other)
		r.passes(5*time.Hour, 6*time.Hour)
		r.wantExamined(0, "the set changed")
	})
	t.Run("a return to work starts again", func(t *testing.T) {
		r := newStallProcRig(t)
		r.processes(stallFakeAgent(), late)
		r.passes(0, 31*time.Minute)
		r.agent.Status = "working"
		r.observe("working", 2, r.now.Add(5*time.Hour))
		r.pass(5 * time.Hour)
		r.agent.Status = "idle"
		r.observe("idle", 3, r.now.Add(5*time.Hour+time.Minute))
		r.passes(5*time.Hour+time.Minute, 6*time.Hour, 11*time.Hour)
		r.wantExamined(0, "less than six hours after the return to work")
		r.pass(11*time.Hour + time.Minute)
		r.wantExamined(1, "six hours after the return to work")
	})
	t.Run("a restart, a failed read and a moved boot time keep the age", func(t *testing.T) {
		r := newStallProcRig(t)
		r.processes(stallFakeAgent(), late)
		r.passes(0, 31*time.Minute)
		r.write("ps.fail", "200")
		r.pass(2 * time.Hour)
		if err := os.Remove(filepath.Join(r.dir, "ps.fail")); err != nil {
			t.Fatal(err)
		}
		r.restart()
		r.processes(stallFakeProc{pid: 100, name: "claude", after: time.Second}, stallFakeProc{pid: 200, name: "server", after: time.Hour + time.Second})
		r.pass(6 * time.Hour)
		r.wantExamined(1, "after six hours")
	})
}

func TestStallStatusIdleAndDoneAgree(t *testing.T) {
	for _, tc := range []struct {
		stored, listed string
		examined       int
	}{
		{"idle", "done", 1},
		{"done", "idle", 1},
		{"working", "idle", 0},
		{"blocked", "idle", 0},
	} {
		t.Run(tc.stored+" listed "+tc.listed, func(t *testing.T) {
			r := newStallProcRig(t)
			r.observe(tc.stored, 2, r.now)
			r.agent.Status = tc.listed
			r.passes(0, 31*time.Minute, 32*time.Minute)
			r.wantExamined(tc.examined, "stored "+tc.stored)
		})
	}
}

func TestStallUnexaminedPaneSaysWhy(t *testing.T) {
	for _, tc := range []struct {
		reason string
		cause  func(*stallProcRig)
	}{
		{"foreground_command", func(r *stallProcRig) {
			r.processes(stallFakeAgent(), stallFakeProc{pid: 200, name: "xcodebuild", after: time.Hour})
		}},
		{"process_unreadable", func(r *stallProcRig) { r.write("pinfo-"+stallProcPane+".json", "not json") }},
		{"state_mismatch", func(r *stallProcRig) {
			sequence := r.m.sequence
			r.m.sequence = func(ctx context.Context, pane string) (int64, string, error) {
				seq, _, err := sequence(ctx, pane)
				return seq, "working", err
			}
		}},
		{"job_unreadable", func(r *stallProcRig) {
			r.m.signalled = func(context.Context, HubActiveJob) (string, bool, error) {
				return "", false, errors.New("events unreadable")
			}
		}},
	} {
		t.Run(tc.reason, func(t *testing.T) {
			r := newStallProcRig(t)
			tc.cause(r)
			stretch := func(start time.Duration, want int) {
				t.Helper()
				r.passes(start, start+29*time.Minute)
				if lines := r.unexamined(); len(lines) != want-1 {
					t.Fatalf("within the limit: %v", lines)
				}
				for pass := range 10 {
					r.pass(start + time.Duration(30+pass)*time.Minute)
				}
				if lines := r.unexamined(); len(lines) != want {
					t.Fatalf("after ten passes: %d lines, want %d\n%s", len(lines), want, r.logs.String())
				}
			}
			stretch(0, 1)
			r.agent.Status = "working"
			r.observe("working", 2, r.now.Add(40*time.Minute))
			r.pass(40 * time.Minute)
			r.agent.Status = "idle"
			r.observe("idle", 3, r.now.Add(41*time.Minute))
			stretch(41*time.Minute, 2)

			line := r.unexamined()[0]
			for _, want := range []string{"level=INFO", "job=job-active", "pane=" + stallProcPane, "idle_s=1800", "reason=" + tc.reason} {
				if !strings.Contains(line, want) {
					t.Errorf("line lacks %q: %s", want, line)
				}
			}
			if got := strings.Contains(line, "processes="); got != (tc.reason == "foreground_command") {
				t.Errorf("processes present=%t: %s", got, line)
			}
			r.wantExamined(0, "unexamined pane")
		})
	}
}

// A lookup that fails drops the pane before the scan's main loop, which must
// not hide it.
func TestStallUnreadableJobLookupSaysWhy(t *testing.T) {
	r := newStallProcRig(t)
	r.processes(stallFakeAgent(), stallFakeProc{pid: 200, name: "xcodebuild", after: time.Hour})
	r.pass(0)
	r.m.lookup = func(context.Context, string) (HubActiveJob, bool, error) {
		return HubActiveJob{}, false, errors.New("index unreadable")
	}
	r.passes(31*time.Minute, 32*time.Minute)
	if lines := r.unexamined(); len(lines) != 1 || !strings.Contains(lines[0], "reason=job_unreadable") || !strings.Contains(lines[0], "job=job-active") {
		t.Fatalf("lines=%v", lines)
	}
}

func TestStallUnexaminedProcessNamesAreBounded(t *testing.T) {
	r := newStallProcRig(t)
	long := strings.Repeat("n", 80)
	r.processes(stallFakeAgent(),
		stallFakeProc{pid: 200, name: long, argv: []string{long, "--secret-argument"}, after: time.Hour},
		stallFakeProc{pid: 201, name: "worker --token=hidden", after: time.Hour},
		stallFakeProc{pid: 202, argv: []string{"/opt/tools/third", "--secret-argument"}, after: time.Hour},
		stallFakeProc{pid: 203, name: "fourth", after: time.Hour},
		stallFakeProc{pid: 204, name: "fifth", after: time.Hour})
	r.passes(0, 31*time.Minute)
	lines := r.unexamined()
	if len(lines) != 1 {
		t.Fatalf("lines=%v", lines)
	}
	want := `processes="[` + strings.Repeat("n", 64) + ` worker third fourth]"`
	if !strings.Contains(lines[0], want) {
		t.Fatalf("line %s lacks %s", lines[0], want)
	}
	for _, secret := range []string{"secret-argument", "token", "/opt/tools", "fifth"} {
		if strings.Contains(lines[0], secret) {
			t.Fatalf("line carries %q: %s", secret, lines[0])
		}
	}
}

// Each skip the scan makes on purpose logs nothing, even beside a command that
// would be the reason otherwise.
func TestStallMeantSkipsLogNothing(t *testing.T) {
	command := stallFakeProc{pid: 200, name: "xcodebuild", after: time.Hour}
	completedAt := func(r *stallProcRig, completed, delivered time.Time) {
		r.m.lastComplete = func(context.Context, string, string) (time.Time, bool, error) { return completed, true, nil }
		r.m.lastDelivery = func(context.Context, HubActiveJob, string, bool) (time.Time, error) { return delivered, nil }
	}
	completedJob := func(r *stallProcRig) {
		r.m.lookup = func(context.Context, string) (HubActiveJob, bool, error) { return HubActiveJob{}, false, nil }
		r.m.completedJob = func(context.Context, string) (HubActiveJob, bool, error) {
			return HubActiveJob{JobID: "job-active", OwnerLane: "owner", Pane: stallProcPane}, true, nil
		}
		r.m.hkJob = func(context.Context, string) (map[string]any, error) {
			return map[string]any{"state": "completed", "task_id": float64(42)}, nil
		}
		completedAt(r, r.now.Add(-time.Hour), r.now)
	}
	for name, tc := range map[string]struct {
		procs []stallFakeProc
		setup func(*stallProcRig)
	}{
		"READY or findings recorded": {[]stallFakeProc{command}, func(r *stallProcRig) { completedAt(r, r.now, r.now.Add(-time.Minute)) }},
		"READY in the job events": {[]stallFakeProc{command}, func(r *stallProcRig) {
			r.m.signalled = func(context.Context, HubActiveJob) (string, bool, error) { return "", true, nil }
		}},
		"ESC": {[]stallFakeProc{command}, func(r *stallProcRig) {
			r.m.escalated = func(context.Context, HubActiveJob) (bool, error) { return true, nil }
		}},
		"owner wait": {[]stallFakeProc{command}, func(r *stallProcRig) {
			r.m.lastAsk = func(context.Context, string, string) (time.Time, bool, error) { return r.now, true, nil }
		}},
		"pushed order": {[]stallFakeProc{command}, func(r *stallProcRig) {
			completedJob(r)
			r.m.hkTask = func(context.Context, string) ([]byte, error) {
				return []byte(`{"state":"reviewing","refs":{"job_id":"job-active"}}`), nil
			}
			r.agent.CWD = r.dir
			r.m.gitRead = func(_ context.Context, _ string, args ...string) ([]byte, error) {
				if args[0] == "log" {
					return fmt.Appendf(nil, "%d\n", r.now.Unix()), nil
				}
				return []byte("abcdef0\n"), nil
			}
		}},
		"terminal task": {[]stallFakeProc{command}, func(r *stallProcRig) {
			completedJob(r)
			r.m.hkTask = func(context.Context, string) ([]byte, error) {
				return []byte(`{"state":"merged","refs":{"job_id":"job-active"}}`), nil
			}
		}},
		"background shells": {nil, func(r *stallProcRig) {
			r.m.read = func(context.Context, string) (string, error) {
				return "✻ Baked for 34s · done 2:17 AM · 1 shell still running\n❯", nil
			}
		}},
	} {
		t.Run(name, func(t *testing.T) {
			r := newStallProcRig(t)
			r.processes(append([]stallFakeProc{stallFakeAgent()}, tc.procs...)...)
			tc.setup(r)
			r.passes(0, 31*time.Minute, 32*time.Minute, 33*time.Minute)
			if lines := r.unexamined(); len(lines) != 0 {
				t.Fatalf("meant skip logged: %v", lines)
			}
		})
	}
}

// One ps call reads every process of a pane, and a failed one costs only that
// pane.
func TestStallStartReadIsOnePerPaneAndPass(t *testing.T) {
	r := newStallProcRig(t)
	const other = "workspace:pane-2"
	helper := stallFakeProc{pid: 200, name: "node", after: 5 * time.Second}
	second := []stallFakeProc{{pid: 300, name: "claude"}, {pid: 400, name: "node", after: 5 * time.Second}}
	r.paneProcesses(stallProcPane, stallFakeAgent(), helper)
	r.paneProcesses(other, second...)
	r.startTimes(append([]stallFakeProc{stallFakeAgent(), helper}, second...)...)
	r.write("ps.fail", "200")
	agents := []HerdrAgentState{r.agent, {PaneID: other, WorkspaceID: "workspace", Label: "worker-synthetic", Status: "idle", Harness: "claude"}}
	r.m.lookup = func(_ context.Context, pane string) (HubActiveJob, bool, error) {
		id := map[string]string{stallProcPane: "job-active", other: "job-other"}[pane]
		return HubActiveJob{JobID: id, OwnerLane: "owner", Pane: pane}, true, nil
	}
	r.m.signalled = func(context.Context, HubActiveJob) (string, bool, error) { return "", false, nil }
	r.m.escalated = func(context.Context, HubActiveJob) (bool, error) { return false, nil }
	r.m.sequence = func(context.Context, string) (int64, string, error) { return 1, "idle", nil }
	for _, at := range []time.Duration{0, 31 * time.Minute} {
		if err := r.m.scan(context.Background(), agents, r.now.Add(at)); err != nil {
			t.Fatal(err)
		}
	}
	r.wantExamined(1, "the pane whose start read works")
	if lines := r.unexamined(); len(lines) != 1 || !strings.Contains(lines[0], "pane="+stallProcPane) {
		t.Fatalf("lines=%v", lines)
	}
	calls, err := os.ReadFile(filepath.Join(r.dir, "ps.calls"))
	if err != nil {
		t.Fatal(err)
	}
	got := strings.Split(strings.TrimSpace(string(calls)), "\n")
	count := map[string]int{}
	for _, call := range got {
		count[call]++
	}
	if len(got) != 4 || count["-o pid=,lstart= -p 100,200"] != 2 || count["-o pid=,lstart= -p 300,400"] != 2 {
		t.Fatalf("ps calls=%q", got)
	}
}
