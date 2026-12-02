package panewire

import (
	"bufio"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"runtime"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/coder/websocket/wsjson"
	"github.com/mgh3326/panewire/internal/fleet"
)

// The child build substitutes only the manager executable invocation. This
// exercises production PREPARE and GRANT without adding a runtime test seam
// or contacting a host service manager.
func TestReleasePrepareThenGrantSealsDeferred(t *testing.T) {
	const managerFixture = "PANEWIRE_TEST_RELEASE_MANAGER_SCRIPT"
	if os.Getenv(managerFixture) == "" {
		scratch := t.TempDir()
		script := filepath.Join(scratch, "manager.sh")
		writeReleaseReadManagerFixture(t, script)
		runReleaseTestOverlay(t, "node_artifact_release_manager.go", []string{managerFixture + "=" + script}, func(code string) string {
			const invocation = "exec.CommandContext(ctx, binary, args...)"
			if strings.Count(code, invocation) != 1 {
				t.Fatal("release manager fixture could not bind the invocation")
			}
			replacement := strings.Replace(code, invocation,
				"exec.CommandContext(ctx, \"/bin/sh\", append([]string{os.Getenv(\""+managerFixture+"\"), binary}, args...)...)", 1)
			return strings.Replace(replacement, "import (", "import (\n\t\"os\"", 1)
		})
		return
	}
	t.Run("quiet", func(t *testing.T) { testReleasePrepareThenGrant(t, false) })
	t.Run("live_reviewer_cap", func(t *testing.T) { testReleasePrepareThenGrant(t, true) })
}

func runReleaseTestOverlay(t *testing.T, source string, bindings []string, rewrite func(string) string) {
	t.Helper()
	source, err := filepath.Abs(source)
	if err != nil {
		t.Fatal(err)
	}
	code, err := os.ReadFile(source)
	if err != nil {
		t.Fatal(err)
	}
	scratch := t.TempDir()
	mock := filepath.Join(scratch, filepath.Base(source))
	if err := os.WriteFile(mock, []byte(rewrite(string(code))), 0600); err != nil {
		t.Fatal(err)
	}
	overlay, err := json.Marshal(map[string]map[string]string{"Replace": {source: mock}})
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(scratch, "overlay.json")
	if err := os.WriteFile(path, overlay, 0600); err != nil {
		t.Fatal(err)
	}
	cmd := exec.CommandContext(t.Context(), "go", "test", "-p", "2", "-overlay", path, "-count=1", "-run", "^"+t.Name()+"$", ".")
	cmd.Env = append(cmd.Environ(), "GOMAXPROCS=4", "GOPROXY=off", "GOTOOLCHAIN=local")
	cmd.Env = append(cmd.Env, bindings...)
	if output, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("offline release fixture: %v\n%s", err, output)
	}
}

func testReleasePrepareThenGrant(t *testing.T, reviewerCapped bool) {
	t.Helper()
	if runReleaseDecisionInChild(t) {
		return
	}
	store, client, grant := currentReleaseDecisionFixture(t)
	config := testReleaseEnrollment(store.root)
	grant.Order.Platform = runtime.GOOS + "/" + runtime.GOARCH
	body := []byte("#!/bin/sh\ncase \"$1\" in\nversion) echo '" + grant.Order.Release + "';;\n" +
		"catalog) echo '{\"source\":{\"source\":\"server\",\"stale\":false}}';;\n" +
		"plan) echo '{\"outcome_code\":\"ADMITTED\"}';;\n*) exit 2;;\nesac\n")
	origin := newReleaseArtifactTestFixture(t, grant.Order.Release, body)
	asset, err := ReleaseAssetName(grant.Order.Release, grant.Order.Platform)
	if err != nil {
		t.Fatal(err)
	}
	origin.asset, origin.manifest = asset, releaseArtifactTestManifestLine(asset, body)
	config.Origin = origin.origin()
	grant.Order.Digest = releaseArtifactTestDigest(body)
	config.CompatibleTags = []string{grant.Incumbent}
	client.jobsInboxRoot, client.spawnJournalDir = filepath.Join(store.root, "inbox"), store.root
	service := &config.Services[0]
	service.Jobs, service.Journal = filepath.Join(client.jobsInboxRoot, "jobs"), client.releaseSpawnJournalPath()
	service.Socket = startReleaseReadinessFixture(t)
	journal, err := openNodeSpawnJournal(client.spawnJournalDir)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = journal.db.Close() })
	if err := os.MkdirAll(service.Jobs, 0700); err != nil {
		t.Fatal(err)
	}
	if err := fleet.BeginCloseOpsDrain(t.Context(), service.Jobs); err != nil {
		t.Fatal(err)
	}
	if reviewerCapped {
		job := daemonReviewerJobPrefix + "fixture"
		writeJobEvent(t, client.jobsInboxRoot, job, 1, "job.claim", map[string]any{"role": "reviewer", "agent_label": job}, store.now())
		writeJobEvent(t, client.jobsInboxRoot, job, 2, "job.spawned", map[string]any{"pane_id": "review:pane", "label": job}, store.now())
	}
	snapshotAt := store.now().Add(-releaseSnapshotAgeMin)
	for path, record := range map[string]any{
		config.Snapshot:      releaseSnapshotProof{Machine: client.machineID, At: snapshotAt},
		config.CloseOpsProof: releaseCloseProof{Machine: client.machineID, Machines: client.machineID, At: snapshotAt, Settled: true},
	} {
		if err := writeArtifactRecord(path, record); err != nil {
			t.Fatal(err)
		}
	}
	profilePath := filepath.Join(store.root, "profile.json")
	if err := writeArtifactRecord(profilePath, config); err != nil {
		t.Fatal(err)
	}
	t.Setenv(nodeReleaseConfigEnv, profilePath)
	t.Setenv(hubReleaseConfigEnv, "")
	trace := filepath.Join(store.root, "manager.trace")
	t.Setenv("PANEWIRE_TEST_RELEASE_TRACE", trace)
	t.Setenv("PANEWIRE_TEST_RELEASE_SELECTOR", filepath.Join(store.root, releaseHostSelector))
	t.Setenv("PANEWIRE_TEST_RELEASE_INCUMBENT", filepath.Join(store.root, "incumbent"))
	t.Setenv("PANEWIRE_TEST_RELEASE_PID", strconv.Itoa(os.Getpid()))

	hub, server := t14Hub(t)
	t.Cleanup(func() { _ = hub.Close() })
	conn := t14Node(t, hub, server, false)
	if err := wsjson.Write(t.Context(), conn, map[string]any{
		"type": "hello", "machine_id": client.machineID, "version": grant.Incumbent,
		"accepting": false, "capabilities": []string{nodeReleaseCapability, nodeReleaseArmCapability},
	}); err != nil {
		t.Fatal(err)
	}
	target := hubReleaseTarget{Platform: grant.Order.Platform, Machines: []string{client.machineID}}
	eventually(t, time.Second, "capable withdrawn node", func() bool {
		hub.mu.Lock()
		defer hub.mu.Unlock()
		return hub.nodes[client.machineID].capabilities[nodeReleaseCapability] &&
			hub.releaseRosterLocked(target.Machines, grant.Incumbent, time.Time{})
	})
	previous := fleet.BuildVersion
	fleet.BuildVersion = grant.Order.Release
	t.Cleanup(func() { fleet.BuildVersion = previous })
	settings := hubReleaseEnrollment{Issue: true, PermitDir: filepath.Join(t.TempDir(), "permit"),
		Nodes: map[string]hubReleaseTarget{client.machineID: target}}
	path := filepath.Join(t.TempDir(), "issuer.json")
	if err := writeArtifactRecord(path, settings); err != nil {
		t.Fatal(err)
	}
	t.Setenv(hubReleaseConfigEnv, path)
	hub.runConfiguredReleaseOrders()
	if _, err := os.Stat(filepath.Join(settings.PermitDir, releasePermitRecord)); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("production order pass reserved a permit: %v", err)
	}
	hub.mu.Lock()
	pending := len(hub.nodeCommands)
	hub.mu.Unlock()
	if pending != 0 {
		t.Fatalf("production order pass sent %d commands", pending)
	}
	commit := &committedNodeRelease{Tag: grant.Order.Release, Generation: grant.Order.Generation,
		Digests: map[string]string{target.Platform: grant.Order.Digest}}
	pass := func() <-chan struct{} {
		done := make(chan struct{})
		go func() {
			defer close(done)
			hub.runReleaseOrders(settings, func() *committedNodeRelease { return commit })
		}()
		return done
	}
	exchange := func(action releaseCommandAction) releaseCommandResult {
		t.Helper()
		command := nodeCommandRead(t, conn)
		args, valid := parseReleaseCommandArgs(command["args"])
		if !valid || args.Action != action {
			t.Fatalf("command = %+v, want %s", args, action)
		}
		got, code := client.runNodeCommand(t.Context(), nodeCommandReleaseOrder, command["args"])
		result, ok := got.(releaseCommandResult)
		if !ok || code != "" {
			t.Fatalf("node result = %+v (%s)", got, code)
		}
		nodeCommandReplyTo(t, conn, command, map[string]any{"result": result})
		return result
	}
	awaitPass := func(done <-chan struct{}) {
		t.Helper()
		eventually(t, 5*time.Second, "hub order pass completed", func() bool {
			select {
			case <-done:
				return true
			default:
				return false
			}
		})
	}
	if reviewerCapped {
		// Advance the fixture clock by one reviewer budget per wall-clock
		// tick while leaving the production census and wait loop intact.
		base, start := store.now(), time.Now()
		client.now = func() time.Time {
			return base.Add(time.Since(start) / (2 * time.Second) * releaseReviewWaitMax)
		}
	}
	done := pass()
	if got := exchange(releaseCommandPrepare); got.State != "preparing" || got.Receipt.Sealed {
		t.Fatalf("fresh PREPARE = %+v", got)
	}
	awaitPass(done)
	eventually(t, 15*time.Second, "PREPARE staged and released its lock", func() bool {
		intent, err := store.hostIntent()
		if err != nil || intent == nil || intent.Phase != releaseStaged {
			return false
		}
		_, release, err := tryArtifactStoreLock(filepath.Join(store.releaseDir(), releasePrepareLock))
		if err != nil {
			return false
		}
		release()
		return true
	})
	if reviewerCapped {
		staged, err := store.hostIntent()
		if err != nil || staged == nil || staged.ReviewWaitFrom.IsZero() {
			t.Fatalf("PREPARE did not wait for the live reviewer: %+v %v", staged, err)
		}
		evidence := client.releaseCensus(t.Context(), config, staged.ReviewWaitFrom)
		if reason, event := evidence.gate(client.nowUTC()); reason != "" || event != "node.release.reviewer_wait_elapsed" || !evidence.ReviewersLive {
			t.Fatalf("fixture did not reach row 8 before GRANT: reason=%q event=%q live=%t", reason, event, evidence.ReviewersLive)
		}
	}
	done = pass()
	if got := exchange(releaseCommandPrepare); got.State != "prepared" || got.Receipt.Sealed {
		t.Fatalf("staged PREPARE replay = %+v", got)
	}
	res := exchange(releaseCommandGrant)
	if res.State != "terminal" || res.Receipt.Event != "node.release.deferred" || !res.Receipt.Sealed {
		t.Fatalf("GRANT = %+v, want sealed deferred", res)
	}
	awaitPass(done)
	intent, err := store.hostIntent()
	if err != nil || intent == nil || intent.Phase != releaseTerminal || !store.selectorMatchesIncumbent(t.Context(), *intent) {
		t.Fatalf("GRANT changed the incumbent or did not seal intent: %+v %v", intent, err)
	}
	replay, _ := client.runReleaseCommand(t.Context(), releaseCommandArgs{Action: releaseCommandStatus, Permit: intent.Grant})
	if !reflect.DeepEqual(replay, res) {
		t.Fatalf("sealed disposition replay = %+v, want %+v", replay, res)
	}
	calls, err := os.ReadFile(trace)
	if err != nil {
		t.Fatal(err)
	}
	want := "/usr/bin/systemctl --user show\n"
	if runtime.GOOS == "darwin" {
		want = "/usr/sbin/lsof -nP -a\n/bin/launchctl print gui/501/fixture\n/bin/ps -p " + strconv.Itoa(os.Getpid()) + "\n/usr/sbin/lsof -a -p\n"
	}
	if string(calls) != want {
		t.Fatalf("manager commands = %q, want only %q", calls, want)
	}
	permit, err := openReleaseActivationStore(settings.PermitDir)
	if err != nil {
		t.Fatal(err)
	}
	if active, err := permit.active(); err != nil || active != nil {
		t.Fatalf("hub did not settle GRANT: %+v %v", active, err)
	}
	outcome, err := permit.disposition(intent.Grant.Order)
	if err != nil || outcome == nil || outcome.Receipt != res.Receipt {
		t.Fatalf("hub disposition = %+v %v", outcome, err)
	}
	next := intent.Grant
	next.Order.Attempt = "after-backoff"
	next.GrantedAt = outcome.SettledAt.Add(releaseReissueBackoff - time.Second)
	if err := permit.reserve(next); !errors.Is(err, errReleasePermitSettled) {
		t.Fatalf("permit reserved inside backoff: %v", err)
	}
	next.GrantedAt = outcome.SettledAt.Add(releaseReissueBackoff)
	if err := permit.reserve(next); err != nil {
		t.Fatalf("permit unusable after backoff: %v", err)
	}
}

func startReleaseReadinessFixture(t *testing.T) string {
	t.Helper()
	dir, err := os.MkdirTemp("", "pw-rel-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	path := filepath.Join(dir, "r.sock")
	listener, err := net.Listen("unix", path)
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		conn, err := listener.Accept()
		if err != nil {
			return
		}
		defer conn.Close()
		_ = conn.SetDeadline(time.Now().Add(time.Second))
		if _, err := bufio.NewReader(conn).ReadString('\n'); err == nil {
			_, _ = fmt.Fprintf(conn, "{\"ok\":false,\"code\":%d,\"error\":%q}\n", ExitUsage, localUnknownOperation)
		}
	}()
	t.Cleanup(func() {
		_ = listener.Close()
		<-done
	})
	return path
}

func writeReleaseReadManagerFixture(t *testing.T, path string) {
	t.Helper()
	const script = `printf '%s %s %s\n' "$1" "$2" "$3" >> "$PANEWIRE_TEST_RELEASE_TRACE"
case "$1 $2 $3" in
  "/usr/bin/systemctl --user show")
    printf 'Id=fixture.service\nLoadState=loaded\nExecStart={ path=%s ; }\nMainPID=%s\nInvocationID=fixture\nKillMode=process\nOOMPolicy=continue\nTimeoutStopUSec=1min\nActiveState=active\nSubState=running\nJob=\n' "$PANEWIRE_TEST_RELEASE_SELECTOR" "$PANEWIRE_TEST_RELEASE_PID";;
  "/bin/launchctl print gui/501/fixture")
    printf 'gui/501/fixture = {\n\tprogram = %s\n\tpid = %s\n\tproperties = abandon process group\n\tstate = running\n}\n' "$PANEWIRE_TEST_RELEASE_SELECTOR" "$PANEWIRE_TEST_RELEASE_PID";;
  "/bin/ps -p $PANEWIRE_TEST_RELEASE_PID") printf 'fixture generation\n';;
  "/usr/sbin/lsof -nP -a") exec "$@";;
  "/usr/sbin/lsof -a -p") printf 'n%s\n' "$PANEWIRE_TEST_RELEASE_INCUMBENT";;
  *) exit 1;;
esac
`
	if err := os.WriteFile(path, []byte(script), 0600); err != nil {
		t.Fatal(err)
	}
}
