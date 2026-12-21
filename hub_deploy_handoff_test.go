package panewire

import (
	"bytes"
	"context"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"
)

const deployTestOperation = "0123456789abcdef"

func deployCheckpointHub(t *testing.T, path string, now func() time.Time) *HubServer {
	t.Helper()
	h := drainHubWithStore(t, path, now)
	if err := h.loadStopNodes(t.Context()); err != nil {
		t.Fatal(err)
	}
	return h
}

func deployCheckpointGate(t *testing.T, h *HubServer, operation string) {
	t.Helper()
	deployGatePhase(t, h, operation, "")
}

func deployGatePhase(t *testing.T, h *HubServer, operation, phase string) (int, string) {
	t.Helper()
	query := url.Values{"operation": {operation}}
	if phase != "" {
		query.Set("phase", phase)
	}
	r := httptest.NewRequest(http.MethodPost, hubRestartGatePath+"?"+query.Encode(), nil)
	r.Header.Set("Authorization", "Bearer "+t14OperatorToken)
	w := httptest.NewRecorder()
	h.Handler().ServeHTTP(w, r)
	if phase == "" {
		if w.Code != http.StatusOK || !strings.Contains(w.Body.String(), `"decision":"go"`) {
			t.Fatalf("restart gate: %d %s", w.Code, w.Body.String())
		}
	}
	return w.Code, w.Body.String()
}

func TestRestartGateEarlyThenLockedBindsCurrentInstance(t *testing.T) {
	path := filepath.Join(t.TempDir(), "hub.sqlite3")
	early := deployCheckpointHub(t, path, time.Now)
	if code, body := deployGatePhase(t, early, deployTestOperation, restartGatePhaseEarly); code != http.StatusOK || !strings.Contains(body, `"decision":"go"`) {
		t.Fatalf("early gate: %d %s", code, body)
	}
	if err := early.Close(); err != nil {
		t.Fatal(err)
	}
	locked := deployCheckpointHub(t, path, time.Now)
	if locked.instanceID == early.instanceID {
		t.Fatal("restarted hub reused the early hub instance")
	}
	if code, body := deployGatePhase(t, locked, deployTestOperation, restartGatePhaseLocked); code != http.StatusOK || !strings.Contains(body, `"decision":"go"`) {
		t.Fatalf("locked gate: %d %s", code, body)
	}
	var bound string
	if err := locked.inbox.store.db.QueryRowContext(t.Context(), "SELECT instance_id FROM hub_deploy_operations WHERE operation_id = ?", deployTestOperation).Scan(&bound); err != nil || bound != locked.instanceID {
		t.Fatalf("bound instance=%q want=%q, error=%v", bound, locked.instanceID, err)
	}
}

func TestRestartGateLockedCheckRejectsDifferentInstance(t *testing.T) {
	path := filepath.Join(t.TempDir(), "hub.sqlite3")
	first := deployCheckpointHub(t, path, time.Now)
	if code, body := deployGatePhase(t, first, deployTestOperation, restartGatePhaseLocked); code != http.StatusOK || !strings.Contains(body, `"decision":"go"`) {
		t.Fatalf("first locked gate: %d %s", code, body)
	}
	if err := first.Close(); err != nil {
		t.Fatal(err)
	}
	second := deployCheckpointHub(t, path, time.Now)
	if second.instanceID == first.instanceID {
		t.Fatal("restarted hub reused the first instance")
	}
	if code, body := deployGatePhase(t, second, deployTestOperation, restartGatePhaseLocked); code != http.StatusServiceUnavailable || !strings.Contains(body, "cannot capture running instance") {
		t.Fatalf("second locked gate: %d %s", code, body)
	}
}

func TestRestartGateEarlyCheckWritesNoInstance(t *testing.T) {
	path := filepath.Join(t.TempDir(), "hub.sqlite3")
	h := deployCheckpointHub(t, path, time.Now)
	if code, body := deployGatePhase(t, h, deployTestOperation, restartGatePhaseEarly); code != http.StatusOK || !strings.Contains(body, `"decision":"go"`) {
		t.Fatalf("early gate: %d %s", code, body)
	}
	var rows int
	if err := h.inbox.store.db.QueryRowContext(t.Context(), "SELECT COUNT(*) FROM hub_deploy_operations").Scan(&rows); err != nil || rows != 0 {
		t.Fatalf("early gate wrote %d instance rows, error=%v", rows, err)
	}
}

func TestHubReadyOperationRollbackAfterCandidateCrash(t *testing.T) {
	path := filepath.Join(t.TempDir(), "hub.sqlite3")
	stop := time.Date(2026, 12, 1, 2, 0, 0, 0, time.UTC)
	now := stop
	incumbent := deployCheckpointHub(t, path, func() time.Time { return now })
	deployCheckpointGate(t, incumbent, deployTestOperation)
	deployCheckpointGate(t, incumbent, deployTestOperation) // early and authoritative checks
	incumbent.nodes["boundary"] = &hubNodeRecord{state: "connected", lastPing: stop.Add(-hubReadyNodeWindow - incumbent.staleAfter)}
	incumbent.nodes["expired"] = &hubNodeRecord{state: "connected", agent: &hubAgent{}, lastKeepaliveSent: stop, lastPing: stop.Add(-hubReadyNodeWindow - incumbent.staleAfter - time.Second)}
	incumbent.nodes["recent"] = &hubNodeRecord{state: "connected", agent: &hubAgent{}, lastPing: stop.Add(-hubReadyNodeWindow - time.Second)}
	now = stop.Add(-hubReadyNodeWindow + time.Second)
	incumbent.disconnect("recent", incumbent.nodes["recent"].agent)
	now = stop
	incumbent.Sweep() // a late sweep cannot extend the expired interval
	incumbent.disconnect("expired", incumbent.nodes["expired"].agent)
	incumbent.Drain(time.Second)
	if err := incumbent.Close(); err != nil {
		t.Fatal(err)
	}
	t.Setenv(hubDatabaseURLEnv, "")
	args := []string{"--operation", deployTestOperation, "--inbox-store", path}
	if rc := runHubPinStopCLI(args, t.Output()); rc != ExitOK {
		t.Fatalf("pin exit=%d", rc)
	}

	candidate := deployCheckpointHub(t, path, time.Now)
	if candidate.instanceID == incumbent.instanceID {
		t.Fatal("candidate reused incumbent identity")
	}
	if err := candidate.Close(); err != nil { // crash after startup, without drain
		t.Fatal(err)
	}
	if rc := runHubPinStopCLI(args, t.Output()); rc != ExitOK {
		t.Fatalf("pin replay after crash exit=%d", rc)
	}
	rollback := deployCheckpointHub(t, path, time.Now)
	server := httptest.NewServer(rollback.Handler())
	t.Cleanup(server.Close)
	client, err := newHubOperatorClient(server.URL, t14OperatorToken, hubCFAccessEnv{}, t441Deps(server), time.Second)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := readHubReadyNodes(t.Context(), client); err == nil || err.Error() != "hub returned HTTP 503" {
		t.Fatalf("legacy rollback after candidate crash: %v", err)
	}
	query := url.Values{"operation": {deployTestOperation}, "phase": {"rollback"}}
	missing, err := probeHubReadyNodes(t.Context(), client, hubDeployReadyNodesPath, query)
	if err != nil || !slices.Equal(missing, []string{"boundary", "recent"}) {
		t.Fatalf("rollback missing=%v error=%v", missing, err)
	}
	rollback.mu.Lock()
	for _, machine := range missing {
		rollback.nodes[machine] = &hubNodeRecord{state: "connected", agent: &hubAgent{}, lastPing: rollback.now()}
	}
	rollback.mu.Unlock()
	token := filepath.Join(t.TempDir(), "operator.env")
	if err := os.WriteFile(token, []byte("HUB_MACHINE_ID=operator\nHUB_TOKEN="+t14OperatorToken+"\n"), 0600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PANEWIRE_HUB_TOKEN_ENV", token)
	t.Setenv("PANEWIRE_HUB_CF_ENV", "")
	t.Setenv("PANEWIRE_HUB_URL", server.URL)
	var output bytes.Buffer
	plan := func(context.Context) (string, error) { return "ADMITTED", nil }
	readyArgs := []string{"--operation", deployTestOperation, "--phase", "rollback", "--timeout", "1s"}
	rc := runHubReadyCLI(readyArgs, &output, &output, t441Deps(server), 10*time.Millisecond, server.URL+"/healthz", plan)
	if rc != ExitOK || output.String() != "ready\n" {
		t.Fatalf("rollback ready exit=%d output=%q", rc, output.String())
	}

	// The admission is not a pass when the store goes down in the plan-to-final-probe gap.
	output.Reset()
	rc = runHubReadyCLI(readyArgs, &output, &output, t441Deps(server), 10*time.Millisecond, server.URL+"/healthz",
		func(context.Context) (string, error) { return "ADMITTED", rollback.inbox.store.close() })
	if rc != ExitFailure || !strings.Contains(output.String(), "HTTP 503") {
		t.Fatalf("final probe exit=%d output=%q", rc, output.String())
	}
}

func TestHubReadyOperationRequiresExactStopEvenAfterEmptyCompletion(t *testing.T) {
	path := filepath.Join(t.TempDir(), "hub.sqlite3")
	first := deployCheckpointHub(t, path, time.Now)
	deployCheckpointGate(t, first, deployTestOperation)
	first.Drain(time.Second)
	if err := first.Close(); err != nil {
		t.Fatal(err)
	}
	second := deployCheckpointHub(t, path, time.Now)
	s := second.inbox.store
	if err := s.pinDeployCheckpoint(t.Context(), deployTestOperation); err != nil {
		t.Fatalf("valid zero-node stop: %v", err)
	}
	cohort, err := s.readDeployCheckpoint(t.Context(), s.db, deployTestOperation)
	if err != nil || cohort == nil || len(cohort) != 0 {
		t.Fatalf("zero-node cohort=%#v error=%v", cohort, err)
	}
	const missingOperation = "fedcba9876543210"
	deployCheckpointGate(t, second, missingOperation)
	if err := s.pinDeployCheckpoint(t.Context(), missingOperation); err == nil {
		t.Fatal("pinned an older checkpoint for an incumbent with no completion")
	}
	r := httptest.NewRequest(http.MethodGet, hubDeployReadyNodesPath+"?operation="+missingOperation+"&phase=forward", nil)
	r.Header.Set("Authorization", "Bearer "+t14OperatorToken)
	w := httptest.NewRecorder()
	second.Handler().ServeHTTP(w, r)
	if w.Code != http.StatusServiceUnavailable {
		t.Fatalf("forward ready=%d, body=%s", w.Code, w.Body.String())
	}
}

func TestHubReadyOperationFinalRecheckDeadline(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
	t.Cleanup(server.Close)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	planned := false
	missing, err := waitHubReady(ctx, 10*time.Millisecond, server.URL, func(context.Context) (string, error) {
		planned = true
		return "ADMITTED", nil
	}, func(ctx context.Context) ([]string, error) {
		if planned {
			cancel()
			return nil, ctx.Err()
		}
		return []string{}, nil
	})
	if err != nil || !slices.Equal(missing, []string{"placement:PENDING"}) {
		t.Fatalf("missing=%v error=%v", missing, err)
	}
}

func TestHubStoreCopyCarriesStopCheckpointAndPin(t *testing.T) {
	source := deployCheckpointHub(t, filepath.Join(t.TempDir(), "source.sqlite3"), time.Now)
	deployCheckpointGate(t, source, deployTestOperation)
	source.nodes["machine-a"] = &hubNodeRecord{state: "connected", lastPing: source.now()}
	source.Drain(time.Second)
	src := source.inbox.store
	if err := src.pinDeployCheckpoint(t.Context(), deployTestOperation); err != nil {
		t.Fatal(err)
	}
	target, err := openLaneInboxStore(filepath.Join(t.TempDir(), "target.sqlite3"))
	if err != nil {
		t.Fatal(err)
	}
	defer target.close()
	read, err := src.beginTx(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	defer read.Rollback()
	write, err := target.beginTx(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	defer write.Rollback()
	from := &storeCopyDB{db: src.db, dialect: src.dialect, sqlite: true}
	to := &storeCopyDB{db: target.db, dialect: target.dialect, sqlite: true}
	for _, table := range storeCopyTables {
		if !slices.Contains([]string{"hub_stop_nodes", "hub_running_instance", "hub_stop_checkpoints", "hub_deploy_operations"}, table.name) {
			continue
		}
		columns, err := storeCopyColumns(t.Context(), write, table.name)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := storeCopyScan(t.Context(), read, from, to, write, table, columns, true); err != nil {
			t.Fatal(err)
		}
	}
	if err := write.Commit(); err != nil {
		t.Fatal(err)
	}
	cohort, err := target.readDeployCheckpoint(t.Context(), target.db, deployTestOperation)
	if err != nil || !slices.Equal(cohort, []string{"machine-a"}) {
		t.Fatalf("copied cohort=%v, error=%v", cohort, err)
	}
	var complete int64
	if err := target.db.QueryRowContext(t.Context(), "SELECT last_seen FROM hub_stop_nodes WHERE machine_id = ''").Scan(&complete); err != nil || complete == 0 {
		t.Fatalf("copied legacy complete marker=%d, error=%v", complete, err)
	}
}
