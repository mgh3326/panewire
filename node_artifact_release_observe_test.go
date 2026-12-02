package panewire

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

// releaseUnitSpec is one systemd unit as the manager reports it.
type releaseUnitSpec struct {
	pid         int
	invocation  string
	job         string
	loadState   string
	execPath    string
	activeState string
	subState    string
}

func (u releaseUnitSpec) properties(name, selector string) string {
	if u.loadState == "" {
		u.loadState = "loaded"
	}
	if u.execPath == "" {
		u.execPath = selector
	}
	if u.activeState == "" {
		u.activeState, u.subState = "active", "running"
	}
	return fmt.Sprintf("Id=%s\nLoadState=%s\nExecStart={ path=%s ; argv[]=fixture }\nMainPID=%d\nInvocationID=%s\nKillMode=process\nOOMPolicy=continue\nTimeoutStopUSec=1min\nActiveState=%s\nSubState=%s\nJob=%s\n",
		name, u.loadState, u.execPath, u.pid, u.invocation, u.activeState, u.subState, u.job)
}

// releaseObserveCase is one row of the classifier table (consult contract B,
// item 3). Each row names the raw situation and the one value Observe must
// return for it.
type releaseObserveCase struct {
	name string
	// units overrides the roster's two healthy, replaced units.
	units map[string]releaseUnitSpec
	// matches overrides the executable probe; ready overrides readiness.
	matches func(pid int) (bool, error)
	ready   func(pid int) bool
	runner  func(context.Context, string, ...string) ([]byte, error)
	// prepare runs once the store exists, before Observe; target names the
	// side being observed. edit changes the saved intent.
	prepare func(t *testing.T, store *releaseArtifactStore, intent releaseHostIntent, target bool)
	edit    func(*releaseHostIntent)
	want    releaseHealth
}

func TestReleaseObserveClassifiesEveryRawSituationOnce(t *testing.T) {
	const a, b = "fixture-a.service", "fixture-b.service"
	fresh := map[string]releaseUnitSpec{a: {pid: 201, invocation: "new-a"}, b: {pid: 202, invocation: "new-b"}}
	with := func(name string, spec releaseUnitSpec) map[string]releaseUnitSpec {
		units := map[string]releaseUnitSpec{a: fresh[a], b: fresh[b]}
		units[name] = spec
		return units
	}
	cases := []releaseObserveCase{
		{name: "every unit replaced, running, ready", want: releaseHealthLocal},
		{name: "hub confirmed the same record", want: releaseHealthConfirmed,
			prepare: func(t *testing.T, store *releaseArtifactStore, intent releaseHostIntent, target bool) {
				observed := releaseObserveFixtureServices(store, nil, nil, nil, fresh).Observe(t.Context(), intent, target)
				if observed != releaseHealthLocal {
					t.Fatalf("setup observation = %v", observed)
				}
				health := store.readReleaseHealth(releaseHealthFile)
				if health == nil {
					t.Fatal("local observation wrote no health record")
				}
				if err := writeArtifactRecord(filepath.Join(store.releaseDir(), releaseConfirmFile), *health); err != nil {
					t.Fatal(err)
				}
			}},
		{name: "unit not found", units: with(b, releaseUnitSpec{loadState: "not-found"}), want: releaseHealthUnproven},
		{name: "profile changed", units: with(b, releaseUnitSpec{pid: 202, invocation: "new-b", execPath: "/elsewhere/binary"}), want: releaseHealthUnproven},
		{name: "queued job", units: with(b, releaseUnitSpec{pid: 202, invocation: "new-b", job: "41"}), want: releaseHealthUnproven},
		{name: "PartOf-propagated job beside a stale unit", want: releaseHealthUnproven,
			// A's restart propagated a job to B while A still shows the old
			// process: restarting again would stack on the manager's work.
			units: map[string]releaseUnitSpec{a: {pid: 101, invocation: "old-a"}, b: {pid: 202, invocation: "new-b", job: "42"}}},
		{name: "MainPID zero", units: with(b, releaseUnitSpec{pid: 0, activeState: "inactive", subState: "dead"}), want: releaseHealthStale},
		{name: "PID equal to baseline", units: with(a, releaseUnitSpec{pid: 101, invocation: "old-a"}), want: releaseHealthStale},
		{name: "wrong executable", units: with(b, releaseUnitSpec{pid: 202, invocation: "new-b"}),
			matches: func(pid int) (bool, error) { return pid != 202, nil }, want: releaseHealthStale},
		{name: "executable probe unavailable",
			matches: func(pid int) (bool, error) { return false, errors.New("/proc entry vanished") }, want: releaseHealthUnproven},
		{name: "not ready (manager)", units: with(b, releaseUnitSpec{pid: 202, invocation: "new-b", activeState: "activating", subState: "start"}),
			want: releaseHealthUnproven},
		{name: "not ready (socket probe)", ready: func(pid int) bool { return pid != 202 }, want: releaseHealthUnproven},
		{name: "health record write failure", want: releaseHealthUnproven,
			prepare: func(t *testing.T, store *releaseArtifactStore, _ releaseHostIntent, _ bool) {
				// A directory in the record's place cannot be replaced by a file.
				if err := os.Mkdir(filepath.Join(store.releaseDir(), releaseHealthFile), 0700); err != nil {
					t.Fatal(err)
				}
			}},
		{name: "manager timeout", want: releaseHealthUnproven,
			runner: func(context.Context, string, ...string) ([]byte, error) { return nil, context.DeadlineExceeded }},
		{name: "a stale unit outranks one that is merely not ready", want: releaseHealthStale,
			units: map[string]releaseUnitSpec{a: {pid: 101, invocation: "old-a"}, b: {pid: 202, invocation: "new-b", activeState: "activating", subState: "start"}}},
		{name: "a manager error outranks a stopped unit", want: releaseHealthUnproven,
			units: map[string]releaseUnitSpec{a: {pid: 0, activeState: "inactive", subState: "dead"}, b: {pid: 202, invocation: "new-b", job: "7"}}},
		{name: "candidate bytes changed after staging", want: releaseHealthUnproven,
			prepare: func(t *testing.T, store *releaseArtifactStore, intent releaseHostIntent, _ bool) {
				if err := os.WriteFile(filepath.Join(store.root, store.targetReleaseLink(intent)), []byte("changed"), 0700); err != nil {
					t.Fatal(err)
				}
			}},
		{name: "roster and baseline disagree", want: releaseHealthUnproven,
			edit: func(intent *releaseHostIntent) { intent.Baseline = intent.Baseline[:1] }},
	}
	for _, tc := range cases {
		for _, side := range []string{"target", "predecessor"} {
			if side == "predecessor" && (tc.name == "candidate bytes changed after staging" || tc.name == "roster and baseline disagree") {
				continue
			}
			t.Run(side+"/"+tc.name, func(t *testing.T) {
				store, intent, _ := prepareReleaseSupervisorFixture(t)
				intent.Services = []releaseServiceTarget{
					{Manager: releaseSystemd, Scope: "user", Name: a, Machine: "node-a", Socket: "/run/a"},
					{Manager: releaseSystemd, Scope: "user", Name: b, Machine: "node-b", Socket: "/run/b"},
				}
				intent.Baseline = []releaseServiceProcess{{PID: 101, Generation: "old-a"}, {PID: 102, Generation: "old-b"}}
				if tc.edit != nil {
					tc.edit(&intent)
				}
				if tc.prepare != nil {
					tc.prepare(t, store, intent, side == "target")
				}
				units := tc.units
				if units == nil {
					units = fresh
				}
				services := releaseObserveFixtureServices(store, tc.runner, tc.matches, tc.ready, units)
				if got := services.Observe(t.Context(), intent, side == "target"); got != tc.want {
					t.Fatalf("Observe(%s) = %v, want %v", side, got, tc.want)
				}
			})
		}
	}
}

// releaseObserveFixtureServices answers manager and process probes from the
// scripted units. Probes default to a replaced, matching, ready process.
func releaseObserveFixtureServices(store *releaseArtifactStore, runner func(context.Context, string, ...string) ([]byte, error),
	matches func(int) (bool, error), ready func(int) bool, units map[string]releaseUnitSpec) enrolledReleaseServices {
	selector := filepath.Join(store.root, releaseHostSelector)
	if runner == nil {
		runner = func(_ context.Context, binary string, args ...string) ([]byte, error) {
			if binary != "/usr/bin/systemctl" || len(args) < 2 || args[1] != "show" {
				return nil, fmt.Errorf("unexpected manager call %s %v", binary, args)
			}
			name := args[len(args)-1]
			spec, ok := units[name]
			if !ok {
				return nil, errors.New("unknown unit " + name)
			}
			return []byte(spec.properties(name, selector)), nil
		}
	}
	return enrolledReleaseServices{store: store, runner: runner, probes: releaseServiceProbes{
		matches: func(_ context.Context, _ releaseManagedService, pid int, _ string) (bool, error) {
			if matches != nil {
				return matches(pid)
			}
			return true, nil
		},
		ready: func(_ context.Context, _ string, pid int) bool { return ready == nil || ready(pid) },
	}}
}

// The record Observe writes names the grant, the side's version and the exact
// process set, so a confirmation can never be replayed for another instance.
func TestReleaseObserveRecordsExactProcessSet(t *testing.T) {
	store, intent, _ := prepareReleaseSupervisorFixture(t)
	intent.Services = []releaseServiceTarget{{Manager: releaseSystemd, Scope: "user", Name: "fixture-a.service", Machine: "node-a", Socket: "/run/a"}}
	intent.Baseline = []releaseServiceProcess{{PID: 101, Generation: "old-a"}}
	units := map[string]releaseUnitSpec{"fixture-a.service": {pid: 201, invocation: "new-a"}}
	services := releaseObserveFixtureServices(store, nil, nil, nil, units)
	var first string
	for _, side := range []struct {
		target  bool
		version string
	}{{true, intent.Grant.Order.Release}, {false, intent.PreviousTag}} {
		if got := services.Observe(t.Context(), intent, side.target); got != releaseHealthLocal {
			t.Fatalf("observe(target=%t) = %v", side.target, got)
		}
		record := store.readReleaseHealth(releaseHealthFile)
		if record == nil || record.Grant != intent.Grant || record.Version != side.version {
			t.Fatalf("record for target=%t = %+v", side.target, record)
		}
		first = record.HealthID
	}
	units["fixture-a.service"] = releaseUnitSpec{pid: 202, invocation: "new-a-again"}
	services.Observe(t.Context(), intent, false)
	if record := store.readReleaseHealth(releaseHealthFile); record == nil || record.HealthID == first {
		t.Fatalf("a different process kept the same health id: %+v", record)
	}
}

// Restart dispatches one command per systemd scope and one per launchd label,
// so PartOf dependents restart together, and never reports success itself.
func TestReleaseRestartDispatchesScopedCommandsAndReturnsNothing(t *testing.T) {
	// Restart runs one command per scope at the same time.
	var mu sync.Mutex
	var calls []string
	services := enrolledReleaseServices{runner: func(_ context.Context, binary string, args ...string) ([]byte, error) {
		mu.Lock()
		defer mu.Unlock()
		calls = append(calls, binary+" "+strings.Join(args, " "))
		return nil, errors.New("manager reply lost after accepting restart")
	}}
	var intent releaseHostIntent
	for _, unit := range []struct{ scope, name string }{{"user", "a.service"}, {"system", "b.service"}, {"user", "c.service"}} {
		intent.Services = append(intent.Services, releaseServiceTarget{Manager: releaseSystemd, Scope: unit.scope, Name: unit.name, Machine: strings.TrimSuffix(unit.name, ".service")})
	}
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	services.Restart(ctx, intent)
	if len(calls) != 2 {
		t.Fatalf("calls = %v, want one per scope", calls)
	}
	joined := strings.Join(calls, "\n")
	if !strings.Contains(joined, "--user restart -- a.service c.service") || !strings.Contains(joined, "--system restart -- b.service") {
		t.Fatalf("calls = %v", calls)
	}
}
