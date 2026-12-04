package fleet

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/mgh3326/panewire/internal/quota/shared"
	"github.com/mgh3326/panewire/internal/quotastop"
)

func TestCreditExhaustedExcludedFromSelection(t *testing.T) {
	a, s := creditFixture(t, balance(0, 24*time.Hour), riskPool(20, 100), "", nil)
	plan, err := a.selectProfile(context.Background(), s)
	if err != nil {
		t.Fatal(err)
	}
	row := candOutcome(plan.record(), "omp-opus", "high")
	if row["outcome"] != "dropped:credit_exhausted" {
		t.Fatalf("zero credit outcome = %v, want dropped:credit_exhausted", row)
	}
}

func TestOmpCreditRejectionStopsJobButQuotedAnswerDoesNot(t *testing.T) {
	for _, tc := range []struct {
		name, message string
		want          bool
	}{
		{"rejection", `{"role":"assistant","stopReason":"error","errorStatus":400,"provider":"anthropic","completedAt":1794461272051,"content":[],"errorMessage":"400 {\"type\":\"error\",\"error\":{\"type\":\"invalid_request_error\",\"message\":\"Your credit balance is too low to access the Anthropic API\"}}"}`, true},
		{"generic provider error type", `{ "role":"assistant", "stopReason":"error", "errorStatus":400, "provider":"anthropic", "completedAt":1794461272051, "errorMessage":"400 {\"error\":{\"type\":\"billing_error\",\"message\":\"Your credit balance is too low to access the Anthropic API\"}}" }`, true},
		{"quoted answer", `{"role":"assistant","stopReason":"stop","content":[{"type":"text","text":"API Error: 400 Your credit balance is too low to access the Anthropic API"}]}`, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			a := testApp(t)
			dir := filepath.Join(a.Home, ".omp", "agent", "sessions", "test")
			if err := os.MkdirAll(dir, 0700); err != nil {
				t.Fatal(err)
			}
			path := filepath.Join(dir, "session.jsonl")
			content := "{\"type\":\"session\",\"cwd\":\"/tmp/project\"}\n{\"type\":\"message\",\"message\":" + tc.message + "}\n"
			if err := os.WriteFile(path, []byte(content), 0600); err != nil {
				t.Fatal(err)
			}
			job := Job{Pane: "p", SpawnRole: "implementer", Receipt: map[string]any{"pool": "anthropic-api", "cwd": "/tmp/project", "harness_session": map[string]any{"kind": "omp", "id": path}}}
			stop, ok := a.quotaStopped(context.Background(), job, Agent{Status: "idle"}, &quotaStopWatch{})
			if ok != tc.want || ok && stop.Pool != "anthropic-api" {
				t.Fatalf("stop = %+v, %t; want pool anthropic-api, %t", stop, ok, tc.want)
			}
		})
	}
}

func TestCreditRejectionPublishesBeforeQuotaStop(t *testing.T) {
	hk := &hkBenchFake{}
	var attempts atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPut && strings.HasSuffix(r.URL.Path, "/observation") && attempts.Add(1) == 1 {
			http.Error(w, "unavailable", http.StatusServiceUnavailable)
			return
		}
		hk.ServeHTTP(w, r)
	}))
	defer srv.Close()
	a, _, jobs, report := quotaStopFixture(t, "implementer", "idle", "")
	if err := os.WriteFile(report, []byte("partial report"), 0600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("HANDOFFKEEP_URL", "https://hk.test.invalid")
	t.Setenv("HANDOFFKEEP_TOKEN_SVC_PANEWIRE", "test-token")
	a.Config.Quota = map[string]any{"url": srv.URL, "accounts": map[string]any{"anthropic-api": "0123456789abcdef"}}
	dir := filepath.Join(a.Home, ".omp", "agent", "sessions", "test")
	if err := os.MkdirAll(dir, 0700); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, "session.jsonl")
	rejected := a.Now()
	message := `{"type":"session","cwd":"/tmp/project"}` + "\n" + fmt.Sprintf(`{"type":"message","message":{"role":"assistant","stopReason":"error","errorStatus":400,"provider":"anthropic","completedAt":%d,"content":[],"errorMessage":"400 {\"type\":\"error\",\"error\":{\"type\":\"invalid_request_error\",\"message\":\"Your credit balance is too low to access the Anthropic API\"}}"}}`, a.Now().UnixMilli()) + "\n"
	if err := os.WriteFile(path, []byte(message), 0600); err != nil {
		t.Fatal(err)
	}
	putEvent(t, a, "j", "job.spawned", map[string]any{"pane_id": "w:p1", "role": "implementer", "pool": "anthropic-api", "cwd": "/tmp/project", "harness_session": map[string]any{"kind": "omp", "id": path}})
	if err := a.watch(context.Background(), []string{"j"}); err != nil {
		t.Fatal(err)
	}
	if attempts.Load() != 2 || len(hk.manual) != 1 || len(hk.manual[0].Buckets) != 1 || hk.manual[0].Buckets[0].UsedPct != 100 || !hk.manual[0].MeasuredAt.Equal(rejected) {
		t.Fatalf("shared observations = %+v", hk.manual)
	}
	if got := str(jobs.record(t, "j"), "end_reason"); got != "quota_stop pool=anthropic-api" {
		t.Fatalf("end_reason = %q, want quota_stop pool=anthropic-api", got)
	}
	if p := lostPayload(t, a); p == nil || str(p, "reason") != "quota_stop" {
		t.Fatalf("quota stop event = %v", p)
	}
}

func TestCreditPlanShowsExhaustionTime(t *testing.T) {
	at := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	a, _ := creditFixture(t, func(now time.Time) *CreditBalance {
		return &CreditBalance{LeftPct: 0, MeasuredAt: at, ExpiresAt: now.Add(time.Hour)}
	}, riskPool(20, 100), "", nil)
	var output bytes.Buffer
	a.Out = &output
	_ = a.planCmd(context.Background(), []string{"--grade", "A", "--t", "T1"})
	if !strings.Contains(output.String(), "reason=credit_exhausted since=2026-01-01T00:00:00Z") {
		t.Fatalf("plan missing closure and time: %s", output.String())
	}
}

func TestCreditClosureSurvivesHubFailureAndReopensOnNewEntry(t *testing.T) {
	a, s := creditBalanceSelectionApp(t, nil)
	rejected := a.Now().Add(-time.Hour)
	expiry := a.Now().Add(24 * time.Hour)
	current := shared.Observation{Kind: "manual", Window: "credit", MeasuredAt: rejected, ExpiresAt: &expiry, Buckets: []shared.Bucket{{Window: "credit", UsedPct: 100, Scope: "account"}}}
	a.SharedLatest = func(context.Context, string) (shared.Latest, error) {
		return shared.Latest{Manual: []shared.Observation{current}}, nil
	}
	a.State = &fakeStateReader{err: errors.New("hub restarted")}
	for i := 0; i < 2; i++ {
		a.fleetLog = nil
		sel, err := a.selectProfile(context.Background(), s)
		if err != nil {
			t.Fatal(err)
		}
		row := candOutcome(sel.record(), "omp-luna", "high")
		if row["outcome"] != "dropped:credit_exhausted" || row["since"] != rejected.Format(time.RFC3339Nano) {
			t.Fatalf("closed pool: %v", row)
		}
	}
	current.MeasuredAt = rejected.Add(time.Minute)
	current.Buckets[0].UsedPct = 30
	a.fleetLog = nil
	sel, err := a.selectProfile(context.Background(), s)
	if err != nil {
		t.Fatal(err)
	}
	if row := candOutcome(sel.record(), "omp-luna", "high"); row["outcome"] == "dropped:credit_exhausted" {
		t.Fatalf("new credit did not reopen pool: %v", row)
	}
}

// orderedCreditStore models hk's measured_at conditional latest pointer. It
// serves one account only: a lease, observation or latest read on any other
// account path is refused, so a wrong fingerprint on either side of the
// store fails the call instead of landing on the right account.
type orderedCreditStore struct {
	account string
	latest  *shared.Observation
}

func (s *orderedCreditStore) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if !strings.HasPrefix(r.URL.Path, "/v1/quota/accounts/"+s.account+"/") {
		http.Error(w, "unexpected account", http.StatusNotFound)
		return
	}
	switch {
	case r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/lease"):
		var req struct {
			Holder string `json:"holder"`
		}
		_ = json.NewDecoder(r.Body).Decode(&req)
		writeJSONBody(w, http.StatusOK, map[string]any{"holder": req.Holder, "acquired": true, "expires_at": "2099-01-01T00:00:00Z"})
	case r.Method == http.MethodDelete && strings.HasSuffix(r.URL.Path, "/lease"):
		w.WriteHeader(http.StatusNoContent)
	case r.Method == http.MethodPut && strings.HasSuffix(r.URL.Path, "/observation"):
		var req struct {
			Observation shared.Observation `json:"observation"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, "invalid", 400)
			return
		}
		if s.latest == nil || !req.Observation.MeasuredAt.Before(s.latest.MeasuredAt) {
			s.latest = &req.Observation
		}
		writeJSONBody(w, http.StatusCreated, req.Observation)
	case r.Method == http.MethodGet && strings.HasSuffix(r.URL.Path, "/latest"):
		manual := []shared.Observation{}
		if s.latest != nil {
			manual = append(manual, *s.latest)
		}
		writeJSONBody(w, http.StatusOK, shared.Latest{Manual: manual})
	default:
		http.Error(w, "unexpected", 500)
	}
}

func TestCreditReplayDoesNotUndoNewManualEntry(t *testing.T) {
	store := &orderedCreditStore{account: "anthropic-api:0123456789abcdef"}
	srv := httptest.NewServer(store)
	defer srv.Close()
	a := benchFakeApp(t, srv)
	at := a.Now().Add(-time.Hour)
	stop := quotastop.Stop{Pool: "anthropic-api", CreditExhaustedAt: at}
	job := Job{}
	if err := a.publishCreditRejection(context.Background(), job, stop); err != nil {
		t.Fatal(err)
	}
	if store.latest == nil || store.latest.Buckets[0].UsedPct != 100 {
		t.Fatalf("closure = %+v", store.latest)
	}
	manual := ManualObservation{Pool: "anthropic-api", Window: "credit", Reason: "top up", MeasuredAt: at.Add(time.Minute).Format(time.RFC3339Nano), Credit: &ManualCredit{RemainingUSD: 50, TotalUSD: 100, ExpiresOn: a.Now().Add(24 * time.Hour).Format("2006-01-02")}}
	if _, err := a.addManual(context.Background(), manual, 0, a.Now()); err != nil {
		t.Fatal(err)
	}
	if err := a.publishCreditRejection(context.Background(), job, stop); err != nil {
		t.Fatal(err)
	}
	if store.latest == nil || store.latest.Buckets[0].UsedPct != 50 {
		t.Fatalf("old rejection replaced new credit: %+v", store.latest)
	}
}

func TestOmpCreditOpenAIProviderError(t *testing.T) {
	a := testApp(t)
	dir := filepath.Join(a.Home, ".omp", "agent", "sessions", "test")
	if err := os.MkdirAll(dir, 0700); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, "session.jsonl")
	header := "{\"type\":\"title\",\"v\":1}\n{\"type\":\"session\",\"cwd\":\"/tmp/project\"}\n"
	rejection := `{"type":"message","timestamp":"2026-01-01T00:00:00Z","message":{"role":"assistant","stopReason":"error","errorStatus":429,"provider":"openai","errorMessage":"429 {\"error\":{\"code\":\"insufficient_quota\",\"message\":\"Quota exceeded\"}}"}}` + "\n"
	job := Job{Receipt: map[string]any{"pool": "openai-api", "cwd": "/tmp/project", "harness_session": map[string]any{"kind": "omp", "id": path}}}
	for _, tc := range []struct {
		name, suffix string
		want         bool
	}{
		{"structured rejection", "", true},
		{"later assistant answer", `{"type":"message","message":{"role":"assistant","stopReason":"stop","content":[{"type":"text","text":"insufficient_quota"}]}}` + "\n", false},
		{"later incomplete record", `{"type":"message"`, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if err := os.WriteFile(path, []byte(header+rejection+tc.suffix), 0600); err != nil {
				t.Fatal(err)
			}
			stop, ok := ompCreditStop(a.Home, job)
			if ok != tc.want {
				t.Fatalf("stop = %+v, %t; want %t", stop, ok, tc.want)
			}
			if ok && (!stop.CreditExhaustedAt.Equal(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)) || stop.Pool != "openai-api") {
				t.Fatalf("wrong rejection: %+v", stop)
			}
		})
	}
}

func TestOmpCreditCommandcodeInsufficientQuotaHK8423(t *testing.T) {
	a := testApp(t)
	dir := filepath.Join(a.Home, ".omp", "agent", "sessions", "test")
	if err := os.MkdirAll(dir, 0700); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, "session.jsonl")
	header := `{"type":"session","cwd":"/tmp/project"}` + "\n"
	rejection := `{"type":"message","timestamp":"2026-12-04T06:50:00Z","message":{"role":"assistant","stopReason":"error","errorStatus":429,"provider":"openai","errorMessage":"429 {\"error\":{\"type\":\"rate_limit_error\",\"param\":\"insufficient_quota\",\"message\":\"You have insufficient credits to make this request\"}}"}}` + "\n"
	if err := os.WriteFile(path, []byte(header+rejection), 0600); err != nil {
		t.Fatal(err)
	}
	job := Job{Receipt: map[string]any{"pool": "commandcode", "cwd": "/tmp/project", "harness_session": map[string]any{"kind": "omp", "id": path}}}
	stop, ok := ompCreditStop(a.Home, job)
	if !ok || stop.Pool != "commandcode" || !stop.CreditExhaustedAt.Equal(time.Date(2026, 12, 4, 6, 50, 0, 0, time.UTC)) {
		t.Fatalf("ompCreditStop = (%+v, %t), want commandcode credit stop", stop, ok)
	}
}

func TestCommandcodeCreditRejectionUsesDurableAccountHandoff(t *testing.T) {
	a := testApp(t)
	a.Config.Quota = map[string]any{"accounts": map[string]any{"commandcode": "0123456789abcdef"}}
	stop := quotastop.Stop{Pool: "commandcode", AccountKey: "commandcode:0123456789abcdef", CreditExhaustedAt: a.Now()}
	if err := a.publishCreditRejection(context.Background(), Job{}, stop); err != nil {
		t.Fatal(err)
	}
	payload := quotaStopPayload(Job{Pane: "w:p1"}, stop)
	if got := payload["account_key"]; got != stop.AccountKey {
		t.Fatalf("quota-stop payload account_key = %v, want %q", got, stop.AccountKey)
	}
	a.Config.Quota = nil
	if err := a.publishCreditRejection(context.Background(), Job{}, quotastop.Stop{Pool: "commandcode", CreditExhaustedAt: a.Now()}); !errors.Is(err, errCreditAccountUnidentifiable) {
		t.Fatalf("missing account error = %v, want unidentifiable", err)
	}
}

func TestOmpCreditSessionID(t *testing.T) {
	a := testApp(t)
	dir := filepath.Join(a.Home, ".omp", "agent", "sessions", "test")
	if err := os.MkdirAll(dir, 0700); err != nil {
		t.Fatal(err)
	}
	data := `{"type":"title","v":1}` + "\n" + `{"type":"session","id":"session-123","cwd":"/tmp/project"}` + "\n" + `{"type":"message","timestamp":"2026-01-01T00:00:00Z","message":{"role":"assistant","stopReason":"error","errorStatus":429,"provider":"openai","errorMessage":"429 {\"error\":{\"code\":\"insufficient_quota\"}}"}}` + "\n"
	if err := os.WriteFile(filepath.Join(dir, "one.jsonl"), []byte(data), 0600); err != nil {
		t.Fatal(err)
	}
	job := Job{Receipt: map[string]any{"pool": "openai-api", "cwd": "/tmp/project", "harness_session": map[string]any{"kind": "omp", "id": "session-123"}}}
	if _, ok := ompCreditStop(a.Home, job); !ok {
		t.Fatal("session ID did not find its unique rejection")
	}
	if err := os.WriteFile(filepath.Join(dir, "two.jsonl"), []byte(data), 0600); err != nil {
		t.Fatal(err)
	}
	if _, ok := ompCreditStop(a.Home, job); ok {
		t.Fatal("ambiguous session ID produced a stop")
	}
}

func creditWatchSession(t *testing.T, a *App, role string) {
	t.Helper()
	dir := filepath.Join(a.Home, ".omp", "agent", "sessions", "test")
	if err := os.MkdirAll(dir, 0700); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, "session.jsonl")
	data := `{"type":"session","cwd":"/tmp/project"}` + "\n" + fmt.Sprintf(`{"type":"message","message":{"role":"assistant","stopReason":"error","errorStatus":400,"provider":"anthropic","completedAt":%d,"errorMessage":"400 {\"error\":{\"type\":\"invalid_request_error\",\"message\":\"Your credit balance is too low\"}}"}}`, a.Now().UnixMilli()) + "\n"
	if err := os.WriteFile(path, []byte(data), 0600); err != nil {
		t.Fatal(err)
	}
	putEvent(t, a, "j", "job.spawned", map[string]any{"pane_id": "w:p1", "role": role, "pool": "anthropic-api", "cwd": "/tmp/project", "harness_session": map[string]any{"kind": "omp", "id": path}})
}

func TestCreditPublicationFailureIsBoundedAndRearmed(t *testing.T) {
	hk := &hkBenchFake{}
	var fail atomic.Bool
	fail.Store(true)
	var attempts atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPut && strings.HasSuffix(r.URL.Path, "/observation") {
			attempts.Add(1)
			if fail.Load() {
				http.Error(w, "unavailable", 503)
				return
			}
		}
		hk.ServeHTTP(w, r)
	}))
	defer srv.Close()
	a, _, jobs, _ := quotaStopFixture(t, "implementer", "idle", "")
	t.Setenv("HANDOFFKEEP_URL", "https://hk.test.invalid")
	t.Setenv("HANDOFFKEEP_TOKEN_SVC_PANEWIRE", "test-token")
	a.Config.Quota = map[string]any{"url": srv.URL, "accounts": map[string]any{"anthropic-api": "0123456789abcdef"}}
	creditWatchSession(t, a, "implementer")
	if err := a.watch(context.Background(), []string{"j"}); err != nil {
		t.Fatal(err)
	}
	if attempts.Load() != 3 {
		t.Fatalf("publication attempts = %d, want 3", attempts.Load())
	}
	if got := str(jobs.record(t, "j"), "state"); got != "spawned" {
		t.Fatalf("job state after failed publication = %q, want spawned until closure is published", got)
	}
	job, err := a.job("j")
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := pendingCreditRejection(job); !ok {
		t.Fatal("failed publication was not recorded for recovery")
	}
	stop, ok := pendingCreditRejection(job)
	if !ok || !creditPublicationPaused(job, stop) {
		t.Fatal("failed publication was not durably paused")
	}
	fail.Store(false)
	started := 0
	if err := a.rearmWatchers(func(id string) error { started++; return a.watch(context.Background(), []string{id, "--rearmed"}) }, func(string) {}, true); err != nil {
		t.Fatal(err)
	}
	if started != 1 || len(hk.manual) != 1 {
		t.Fatalf("rearm started=%d, published=%d", started, len(hk.manual))
	}
	if got := str(jobs.record(t, "j"), "end_reason"); got != "quota_stop pool=anthropic-api" {
		t.Fatalf("end reason after recovered publication = %q", got)
	}
	job, err = a.job("j")
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := pendingCreditRejection(job); ok {
		t.Fatal("published rejection remained pending")
	}
}

func TestCreditPermanentPublishFailureDoesNotRearmUntilAccountIsKnown(t *testing.T) {
	a, runner, _, _ := quotaStopFixture(t, "implementer", "idle", "")
	creditWatchSession(t, a, "implementer")
	if err := a.watch(context.Background(), []string{"j"}); err != nil {
		t.Fatal(err)
	}

	starts := 0
	for range 3 {
		if err := a.rearmWatchers(func(string) error {
			starts++
			return nil
		}, func(string) {}, true); err != nil {
			t.Fatal(err)
		}
	}
	if starts != 0 {
		t.Fatalf("pending permanent rejection rearmed %d times without an identifiable account", starts)
	}
	job, err := a.job("j")
	if err != nil {
		t.Fatal(err)
	}
	stop, ok := pendingCreditRejection(job)
	if !ok || !creditPublicationPaused(job, stop) {
		t.Fatal("permanent rejection did not enter durable paused state")
	}
	notices := 0
	for _, call := range runner.Calls {
		if call.Name == "panewire" && slices.Contains(call.Args, "emit") && strings.Contains(strings.Join(call.Args, " "), "CREDIT_CLOSE_PAUSED") {
			notices++
		}
	}
	if notices != 1 {
		t.Fatalf("operator notices = %d, want one", notices)
	}
}

func TestCommandcodeCreditWithoutAccountPausesAndWaitsForRearm(t *testing.T) {
	a, _, _, _ := quotaStopFixture(t, "implementer", "idle", "")
	at := time.Date(2026, 12, 4, 7, 0, 0, 0, time.UTC).Format(time.RFC3339Nano)
	putEvent(t, a, "j", "job.spawned", map[string]any{"pane_id": "w:p1", "role": "implementer", "pool": "commandcode"})
	putEvent(t, a, "j", "job.credit_rejection", map[string]any{"pool": "commandcode", "at": at})
	putEvent(t, a, "j", "job.credit_publication_paused", map[string]any{"pool": "commandcode", "at": at})
	a.Config.Quota = nil
	starts := 0
	if err := a.rearmWatchers(func(string) error { starts++; return nil }, func(string) {}, true); err != nil {
		t.Fatal(err)
	}
	if starts != 0 {
		t.Fatalf("a pending Command Code stop without an account rearmed %d watchers, want 0", starts)
	}
	a.Config.Quota = map[string]any{"accounts": map[string]any{"commandcode": "0123456789abcdef"}}
	if err := a.rearmWatchers(func(string) error { starts++; return nil }, func(string) {}, true); err != nil {
		t.Fatal(err)
	}
	if starts != 1 {
		t.Fatalf("a pending Command Code stop with a now-known account rearmed %d watchers, want 1", starts)
	}
}

func TestSettledCommandcodeCreditWithoutAccountPausesAndExits(t *testing.T) {
	a, _, _, _ := quotaStopFixture(t, "implementer", "idle", "")
	at := time.Date(2026, 12, 4, 7, 0, 0, 0, time.UTC).Format(time.RFC3339Nano)
	putEvent(t, a, "j", "job.credit_rejection", map[string]any{"pool": "commandcode", "at": at})
	putEvent(t, a, "j", "job.lost", map[string]any{"reason": hubCloseLostReason, "final": true})
	a.Config.Quota = nil
	sleeps := 0
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	a.Sleep = func(context.Context, time.Duration) error {
		sleeps++
		cancel()
		return context.Canceled
	}
	if err := a.watch(ctx, []string{"j"}); err != nil {
		t.Fatal(err)
	}
	if sleeps != 0 {
		t.Fatalf("settled missing-account watcher slept %d times, want immediate exit after pause", sleeps)
	}
	job, err := a.job("j")
	if err != nil {
		t.Fatal(err)
	}
	stop, ok := pendingCreditRejection(job)
	if !ok || !creditPublicationPaused(job, stop) {
		t.Fatal("settled missing-account rejection was not durably paused")
	}
}

func TestCommandcodeMarkOnlyRelayIsDurableAndDoesNotEndJob(t *testing.T) {
	a, _, _, _ := quotaStopFixture(t, "implementer", "idle", "")
	at := time.Date(2026, 12, 4, 7, 0, 0, 0, time.UTC)
	stop := quotastop.Stop{Pool: "commandcode", AccountKey: "commandcode:0123456789abcdef", CreditExhaustedAt: at}
	job, err := a.job("j")
	if err != nil {
		t.Fatal(err)
	}
	if err := a.queueCommandcodeCreditMark(context.Background(), job, stop); err != nil {
		t.Fatal(err)
	}
	job, err = a.job("j")
	if err != nil {
		t.Fatal(err)
	}
	var count int
	for _, event := range job.Events {
		if event.Kind == "job.lost" && boolean(event.Payload, "account_mark_only", false) {
			count++
			if str(event.Payload, "account_key") != stop.AccountKey || str(event.Payload, "credit_exhausted_at") != at.Format(time.RFC3339Nano) {
				t.Fatalf("mark-only relay payload = %+v", event.Payload)
			}
		}
	}
	if count != 1 {
		t.Fatalf("durable account mark relays = %d, want 1", count)
	}
	if got := viewLedger(job.Events).Ended; got != "" {
		t.Fatalf("account mark-only relay ended local job as %q", got)
	}
	if err := a.queueCommandcodeCreditMark(context.Background(), job, stop); err != nil {
		t.Fatal(err)
	}
	job, err = a.job("j")
	if err != nil {
		t.Fatal(err)
	}
	count = 0
	for _, event := range job.Events {
		if event.Kind == "job.lost" && boolean(event.Payload, "account_mark_only", false) {
			count++
		}
	}
	if count != 1 {
		t.Fatalf("replaying mark helper wrote %d relays, want one", count)
	}
}

func TestRecoveredCreditPublicationNeverHandsOffResumedPane(t *testing.T) {
	hk := &hkBenchFake{}
	var fail atomic.Bool
	fail.Store(true)
	var attempts atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPut && strings.HasSuffix(r.URL.Path, "/observation") {
			attempts.Add(1)
			if fail.Load() {
				http.Error(w, "unavailable", 503)
				return
			}
		}
		hk.ServeHTTP(w, r)
	}))
	defer srv.Close()
	a, runner, jobs, _ := quotaStopFixture(t, "implementer", "idle", "")
	t.Setenv("HANDOFFKEEP_URL", "https://hk.test.invalid")
	t.Setenv("HANDOFFKEEP_TOKEN_SVC_PANEWIRE", "test-token")
	a.Config.Quota = map[string]any{"url": srv.URL, "accounts": map[string]any{"anthropic-api": "0123456789abcdef"}}
	creditWatchSession(t, a, "implementer")
	if err := a.watch(context.Background(), []string{"j"}); err != nil {
		t.Fatal(err)
	}
	if attempts.Load() != 3 {
		t.Fatalf("initial publication attempts = %d, want 3", attempts.Load())
	}
	fail.Store(false)
	original := runner.Do
	runner.Do = func(c Command) Result {
		if c.Name == "herdr" && strings.Join(c.Args, " ") == "agent list" {
			return Result{Out: `{"result":{"agents":[{"pane_id":"w:p1","agent_status":"working","state_change_seq":8}]}}`}
		}
		return original(c)
	}
	started := 0
	if err := a.rearmWatchers(func(id string) error {
		started++
		return a.watch(context.Background(), []string{id, "--rearmed"})
	}, func(string) {}, true); err != nil {
		t.Fatal(err)
	}
	if started != 1 || len(hk.manual) != 1 {
		t.Fatalf("recovery started=%d, published=%d", started, len(hk.manual))
	}
	if slices.Contains(eventKindsOf(t, a, "j"), "job.lost") || str(jobs.record(t, "j"), "state") != "spawned" {
		t.Fatal("recovery handed off a pane that had resumed")
	}
	job, err := a.job("j")
	if err != nil {
		t.Fatal(err)
	}
	if _, pending := pendingCreditRejection(job); pending {
		t.Fatal("recovered publication remained pending")
	}
}

func TestSafeCreditStopHandoffRequiresReachableHerdrAndUnchangedPane(t *testing.T) {
	at := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	seq := int64(7)
	job := Job{Events: []Event{{
		Kind: "job.credit_rejection",
		Payload: map[string]any{
			"pool":             "anthropic-api",
			"at":               at.Format(time.RFC3339Nano),
			"state_change_seq": float64(seq),
		},
	}}}
	stop := quotastop.Stop{Pool: "anthropic-api", CreditExhaustedAt: at}
	for _, tc := range []struct {
		name           string
		reachable      bool
		present        bool
		status         string
		stateChangeSeq *int64
		want           bool
	}{
		{name: "unchanged idle pane", reachable: true, present: true, status: "idle", stateChangeSeq: &seq, want: true},
		{name: "Herdr unavailable", reachable: false, present: true, status: "idle", stateChangeSeq: &seq},
		{name: "pane resumed", reachable: true, present: true, status: "working", stateChangeSeq: &seq},
		{name: "pane changed", reachable: true, present: true, status: "idle", stateChangeSeq: ptr(int64(8))},
		{name: "pane absent", reachable: true, status: "idle", stateChangeSeq: &seq},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got := safeCreditStopHandoff(job, stop, Agent{Status: tc.status, StateChangeSeq: tc.stateChangeSeq}, tc.present, tc.reachable)
			if got != tc.want {
				t.Fatalf("safe handoff = %t, want %t", got, tc.want)
			}
		})
	}
}

// A herdr that omits state_change_seq cannot prove the pane unchanged, so the
// idle or done check stands alone when either side has no seq (hk 4505).
func TestSafeCreditStopHandoffFallsBackToStatusWithoutStateChangeSeq(t *testing.T) {
	at := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	seq := int64(7)
	rejection := func(payload map[string]any) Job {
		payload["pool"], payload["at"] = "anthropic-api", at.Format(time.RFC3339Nano)
		return Job{Events: []Event{{Kind: "job.credit_rejection", Payload: payload}}}
	}
	withSeq := rejection(map[string]any{"state_change_seq": float64(seq)})
	withoutSeq := rejection(map[string]any{})
	stop := quotastop.Stop{Pool: "anthropic-api", CreditExhaustedAt: at}
	for _, tc := range []struct {
		name  string
		job   Job
		agent Agent
		want  bool
	}{
		{name: "pane seq missing, idle", job: withSeq, agent: Agent{Status: "idle"}, want: true},
		{name: "pane seq missing, done", job: withSeq, agent: Agent{Status: "done"}, want: true},
		{name: "pane seq missing, working", job: withSeq, agent: Agent{Status: "working"}, want: false},
		{name: "rejection seq missing, idle", job: withoutSeq, agent: Agent{Status: "idle", StateChangeSeq: &seq}, want: true},
		{name: "rejection seq missing, working", job: withoutSeq, agent: Agent{Status: "working", StateChangeSeq: &seq}, want: false},
		{name: "no rejection recorded", job: Job{}, agent: Agent{Status: "idle", StateChangeSeq: &seq}, want: false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := safeCreditStopHandoff(tc.job, stop, tc.agent, true, true); got != tc.want {
				t.Fatalf("safe handoff = %t, want %t", got, tc.want)
			}
		})
	}
}

// The credit-rejected idle worker of a herdr that omits state_change_seq is
// handed off like any other: the job ends lost with the quota-stop reason
// (grace zero), not left spawned on an exhausted account (hk 4505).
func TestCreditHandOffWhenHerdrOmitsStateChangeSeq(t *testing.T) {
	hk := &hkBenchFake{}
	srv := httptest.NewServer(hk)
	defer srv.Close()
	a, runner, jobs, _ := quotaStopFixture(t, "implementer", "idle", "")
	t.Setenv("HANDOFFKEEP_URL", "https://hk.test.invalid")
	t.Setenv("HANDOFFKEEP_TOKEN_SVC_PANEWIRE", "test-token")
	a.Config.Quota = map[string]any{"url": srv.URL, "accounts": map[string]any{"anthropic-api": "0123456789abcdef"}}
	a.QuotaHandOffGrace = 0
	creditWatchSession(t, a, "implementer")
	original := runner.Do
	runner.Do = func(c Command) Result {
		if c.Name == "herdr" && strings.Join(c.Args, " ") == "agent list" {
			return Result{Out: `{"result":{"agents":[{"pane_id":"w:p1","agent_status":"idle"}]}}`}
		}
		return original(c)
	}
	if err := a.watch(context.Background(), []string{"j"}); err != nil {
		t.Fatal(err)
	}
	rec := jobs.record(t, "j")
	if str(rec, "state") != "lost" || !strings.HasPrefix(str(rec, "end_reason"), "quota_stop pool=anthropic-api") {
		t.Fatalf("credit-rejected idle pane without seq: state=%v end_reason=%q, want lost quota_stop", rec["state"], rec["end_reason"])
	}
}

// The pane resumes while the rejection is written to the shared store. The
// hand-off decision reads the agent list after that write, not the snapshot
// taken before it, so the resumed pane is not ended (hk 4505).
func TestCreditRejectionDoesNotHandOffPaneResumedDuringPublish(t *testing.T) {
	hk := &hkBenchFake{}
	var resumed atomic.Bool
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hk.ServeHTTP(w, r)
		if r.Method == http.MethodPut && strings.HasSuffix(r.URL.Path, "/observation") {
			resumed.Store(true)
		}
	}))
	defer srv.Close()
	a, runner, jobs, _ := quotaStopFixture(t, "implementer", "idle", "")
	t.Setenv("HANDOFFKEEP_URL", "https://hk.test.invalid")
	t.Setenv("HANDOFFKEEP_TOKEN_SVC_PANEWIRE", "test-token")
	a.Config.Quota = map[string]any{"url": srv.URL, "accounts": map[string]any{"anthropic-api": "0123456789abcdef"}}
	a.QuotaHandOffGrace = 0
	creditWatchSession(t, a, "implementer")
	original := runner.Do
	runner.Do = func(c Command) Result {
		if c.Name == "herdr" && strings.Join(c.Args, " ") == "agent list" {
			if resumed.Load() {
				return Result{Out: `{"result":{"agents":[{"pane_id":"w:p1","agent_status":"working","state_change_seq":8}]}}`}
			}
			return Result{Out: `{"result":{"agents":[{"pane_id":"w:p1","agent_status":"idle","state_change_seq":7}]}}`}
		}
		return original(c)
	}
	if err := a.watch(context.Background(), []string{"j"}); err != nil {
		t.Fatal(err)
	}
	if !resumed.Load() {
		t.Fatal("fixture never published the rejection")
	}
	if got := str(jobs.record(t, "j"), "state"); got != "spawned" {
		t.Fatalf("job state = %q after the pane resumed during publication, want spawned", got)
	}
	if slices.Contains(eventKindsOf(t, a, "j"), "job.lost") {
		t.Fatal("resumed pane was handed off on a pre-publish snapshot")
	}
}

// herdr fails the agent list read right after the rejection is published. The
// rejection stays pending until a pane row is read, so the idle pane is still
// handed off once herdr answers again (hk 4505).
func TestCreditHandOffWaitsForHerdrAfterPublication(t *testing.T) {
	hk := &hkBenchFake{}
	srv := httptest.NewServer(hk)
	defer srv.Close()
	a, runner, jobs, _ := quotaStopFixture(t, "implementer", "idle", "")
	t.Setenv("HANDOFFKEEP_URL", "https://hk.test.invalid")
	t.Setenv("HANDOFFKEEP_TOKEN_SVC_PANEWIRE", "test-token")
	a.Config.Quota = map[string]any{"url": srv.URL, "accounts": map[string]any{"anthropic-api": "0123456789abcdef"}}
	a.QuotaHandOffGrace = 0
	creditWatchSession(t, a, "implementer")
	original := runner.Do
	lists := 0
	runner.Do = func(c Command) Result {
		if c.Name == "herdr" && strings.Join(c.Args, " ") == "agent list" {
			lists++
			if lists == 2 {
				return Result{Code: 1, Err: "herdr unavailable"}
			}
			return Result{Out: `{"result":{"agents":[{"pane_id":"w:p1","agent_status":"idle","state_change_seq":7}]}}`}
		}
		return original(c)
	}
	if err := a.watch(context.Background(), []string{"j"}); err != nil {
		t.Fatal(err)
	}
	rec := jobs.record(t, "j")
	if str(rec, "state") != "lost" || !strings.HasPrefix(str(rec, "end_reason"), "quota_stop pool=anthropic-api") {
		t.Fatalf("idle pane after herdr outage: state=%v end_reason=%q, want lost quota_stop", rec["state"], rec["end_reason"])
	}
}

// The fresh row after publication omits state_change_seq. The hand-off keeps
// the seq the rejection was read in, so a later row with a changed seq shows
// the pane moved on: the job is reprompted, not ended at the grace (hk 4505).
func TestCreditHandOffKeepsRejectionSeqWhenFreshRowOmitsIt(t *testing.T) {
	hk := &hkBenchFake{}
	srv := httptest.NewServer(hk)
	defer srv.Close()
	a, runner, jobs, _ := quotaStopFixture(t, "implementer", "idle", "")
	t.Setenv("HANDOFFKEEP_URL", "https://hk.test.invalid")
	t.Setenv("HANDOFFKEEP_TOKEN_SVC_PANEWIRE", "test-token")
	t.Setenv("PANEWIRE_COMPLETION_TIMEOUT_S", "600")
	a.Config.Quota = map[string]any{"url": srv.URL, "accounts": map[string]any{"anthropic-api": "0123456789abcdef"}}
	a.QuotaHandOffGrace = 2 * time.Minute
	creditWatchSession(t, a, "implementer")
	original := runner.Do
	lists := 0
	runner.Do = func(c Command) Result {
		if c.Name == "herdr" && strings.Join(c.Args, " ") == "agent list" {
			lists++
			switch lists {
			case 1:
				return Result{Out: `{"result":{"agents":[{"pane_id":"w:p1","agent_status":"idle","state_change_seq":7}]}}`}
			case 2:
				return Result{Out: `{"result":{"agents":[{"pane_id":"w:p1","agent_status":"idle"}]}}`}
			default:
				return Result{Out: `{"result":{"agents":[{"pane_id":"w:p1","agent_status":"idle","state_change_seq":8}]}}`}
			}
		}
		return original(c)
	}
	if err := a.watch(context.Background(), []string{"j"}); err != nil {
		t.Fatal(err)
	}
	if got := str(jobs.record(t, "j"), "state"); got == "lost" {
		t.Fatal("pane that moved on during the grace ended lost")
	}
	if !slices.Contains(eventKindsOf(t, a, "j"), "job.reprompted") {
		t.Fatal("pane that moved on during the grace was not reprompted")
	}
}

func TestCreditCounselPublishesWithoutEndingJob(t *testing.T) {
	hk := &hkBenchFake{}
	srv := httptest.NewServer(hk)
	defer srv.Close()
	a, _, jobs, _ := quotaStopFixture(t, "consult", "idle", "")
	t.Setenv("HANDOFFKEEP_URL", "https://hk.test.invalid")
	t.Setenv("HANDOFFKEEP_TOKEN_SVC_PANEWIRE", "test-token")
	a.Config.Quota = map[string]any{"url": srv.URL, "accounts": map[string]any{"anthropic-api": "0123456789abcdef"}}
	creditWatchSession(t, a, "consult")
	if err := a.watch(context.Background(), []string{"j"}); err != nil {
		t.Fatal(err)
	}
	if len(hk.manual) != 1 {
		t.Fatalf("published observations = %d, want 1", len(hk.manual))
	}
	if got := str(jobs.record(t, "j"), "state"); got != "spawned" {
		t.Fatalf("counsel job ended: %q", got)
	}
	if p := lostPayload(t, a); p != nil {
		t.Fatalf("counsel quota handoff = %v", p)
	}
}

func TestCreditHandOffRecognizesResumedPane(t *testing.T) {
	seq := int64(1)
	h := quotaHandOff{stop: quotastop.Stop{Pool: "anthropic-api", CreditExhaustedAt: time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)}, seq: &seq, active: true}
	if h.unchanged(Agent{Status: "working", StateChangeSeq: &seq}) {
		t.Fatal("working pane considered unchanged")
	}
	next := int64(2)
	if h.unchanged(Agent{Status: "idle", StateChangeSeq: &next}) {
		t.Fatal("changed pane considered unchanged")
	}
}

func TestCreditSpawnReceiptKeepsAdmittedAccount(t *testing.T) {
	a, s, _ := ompSpawnFixture(t)
	const admitted = "anthropic-api:0123456789abcdef"
	q := a.Quota.(*fakeQuota)
	q.GateDo = func(QuotaRequest) (string, error) {
		return `{"schema":"scopefuel.gate.v1","provider_id":"anthropic-api","profile":"omp-opus","ok":true,"exit_code":0,"reading_account_key":"` + admitted + `"}`, nil
	}
	if err := a.Spawn(context.Background(), s); err != nil {
		t.Fatal(err)
	}
	job, err := a.job(s.Job)
	if err != nil {
		t.Fatal(err)
	}
	if got := str(job.Receipt, "account_key"); got != admitted {
		t.Fatalf("spawn receipt account = %q, want admitted %q", got, admitted)
	}
}

func TestCreditWatcherResumedDuringHandoff(t *testing.T) {
	hk := &hkBenchFake{}
	srv := httptest.NewServer(hk)
	defer srv.Close()
	a, runner, jobs, _ := quotaStopFixture(t, "implementer", "idle", "")
	t.Setenv("HANDOFFKEEP_URL", "https://hk.test.invalid")
	t.Setenv("HANDOFFKEEP_TOKEN_SVC_PANEWIRE", "test-token")
	t.Setenv("PANEWIRE_COMPLETION_TIMEOUT_S", "600")
	a.Config.Quota = map[string]any{"url": srv.URL, "accounts": map[string]any{"anthropic-api": "0123456789abcdef"}}
	a.QuotaHandOffGrace = 2 * time.Minute
	creditWatchSession(t, a, "implementer")
	original := runner.Do
	lists := 0
	runner.Do = func(c Command) Result {
		if c.Name == "herdr" && strings.Join(c.Args, " ") == "agent list" {
			// List 1 is the loop's snapshot, list 2 the read after the
			// publication (which decides the hand-off), list 3 the resume.
			lists++
			if lists > 2 {
				return Result{Out: `{"result":{"agents":[{"pane_id":"w:p1","agent_status":"working","state_change_seq":8}]}}`}
			}
		}
		return original(c)
	}
	if err := a.watch(context.Background(), []string{"j"}); err != nil {
		t.Fatal(err)
	}
	if got := str(jobs.record(t, "j"), "state"); got == "lost" {
		t.Fatal("resumed job ended lost")
	}
	if !slices.Contains(eventKindsOf(t, a, "j"), "job.reprompted") {
		t.Fatal("resumed job was not reprompted")
	}
}

func TestCreditPendingPublicationKeepsJobDirectory(t *testing.T) {
	r := newTTLRig(t)
	r.seedJob("j1")
	putEvent(t, r.a, "j1", "job.credit_rejection", map[string]any{"pool": "anthropic-api", "at": r.a.Now().Format(time.RFC3339Nano)})
	r.age("j1")
	out := r.pass(true)
	wantKeep(t, r, out, "j1", "credit-publication-pending")
}

func TestCreditSpawnRejectsMismatchedAdmittedAccount(t *testing.T) {
	a, s, _ := ompSpawnFixture(t)
	q := a.Quota.(*fakeQuota)
	q.GateDo = func(QuotaRequest) (string, error) {
		return `{"schema":"scopefuel.gate.v1","provider_id":"anthropic-api","profile":"omp-opus","ok":true,"exit_code":0,"reading_account_key":"openai-api:0123456789abcdef"}`, nil
	}
	if err := a.Spawn(context.Background(), s); err == nil || !strings.Contains(err.Error(), "reading account") {
		t.Fatalf("mismatched admitted account error = %v", err)
	}
}

func TestCreditTerminalPaneStillPublishes(t *testing.T) {
	hk := &hkBenchFake{}
	srv := httptest.NewServer(hk)
	defer srv.Close()
	a, _, _, _ := quotaStopFixture(t, "implementer", "idle", "")
	t.Setenv("HANDOFFKEEP_URL", "https://hk.test.invalid")
	t.Setenv("HANDOFFKEEP_TOKEN_SVC_PANEWIRE", "test-token")
	a.Config.Quota = map[string]any{"url": srv.URL, "accounts": map[string]any{"anthropic-api": "0123456789abcdef"}}
	creditWatchSession(t, a, "implementer")
	if err := a.Sleep(context.Background(), 2*time.Second); err != nil {
		t.Fatal(err)
	}
	putEvent(t, a, "j", "job.completed", map[string]any{})
	job, err := a.job("j")
	if err != nil || !job.Terminal {
		t.Fatalf("fixture is not terminal: %+v, %v", job, err)
	}
	if err := a.watch(context.Background(), []string{"j"}); err != nil {
		t.Fatal(err)
	}
	if len(hk.manual) != 1 {
		t.Fatalf("terminal job published %d observations, want 1", len(hk.manual))
	}
}

func TestCreditCounselFailureKeepsJobLive(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { http.Error(w, "unavailable", 503) }))
	defer srv.Close()
	a, _, jobs, _ := quotaStopFixture(t, "consult", "idle", "")
	t.Setenv("HANDOFFKEEP_URL", "https://hk.test.invalid")
	t.Setenv("HANDOFFKEEP_TOKEN_SVC_PANEWIRE", "test-token")
	a.Config.Quota = map[string]any{"url": srv.URL, "accounts": map[string]any{"anthropic-api": "0123456789abcdef"}}
	creditWatchSession(t, a, "consult")
	if err := a.watch(context.Background(), []string{"j"}); err != nil {
		t.Fatal(err)
	}
	if got := str(jobs.record(t, "j"), "state"); got != "spawned" {
		t.Fatalf("counsel state = %q, want spawned", got)
	}
}

func TestCreditEscalationReleasesWhenHerdrUnavailable(t *testing.T) {
	a, runner, _, _ := quotaStopFixture(t, "implementer", "idle", "")
	putEvent(t, a, "j", "job.escalate", map[string]any{})
	runner.Do = func(c Command) Result {
		if c.Name == "herdr" {
			return Result{Code: 1, Err: "offline"}
		}
		return Result{}
	}
	if err := a.watch(context.Background(), []string{"j"}); err != nil {
		t.Fatalf("escalation failed when herdr unavailable: %v", err)
	}
	if st, _ := ledgerState(t, a, "j"); st != "released" {
		t.Fatalf("quota state = %s, want released", st)
	}
}

func TestCreditEscalatedJobDoesNotAnnounceStop(t *testing.T) {
	hk := &hkBenchFake{}
	srv := httptest.NewServer(hk)
	defer srv.Close()
	a, _, _, _ := quotaStopFixture(t, "implementer", "idle", "")
	t.Setenv("HANDOFFKEEP_URL", "https://hk.test.invalid")
	t.Setenv("HANDOFFKEEP_TOKEN_SVC_PANEWIRE", "test-token")
	a.Config.Quota = map[string]any{"url": srv.URL, "accounts": map[string]any{"anthropic-api": "0123456789abcdef"}}
	creditWatchSession(t, a, "implementer")
	putEvent(t, a, "j", "job.escalate", map[string]any{})
	if err := a.watch(context.Background(), []string{"j"}); err != nil {
		t.Fatal(err)
	}
	if p := lostPayload(t, a); p != nil {
		t.Fatalf("escalated job announced quota stop: %v", p)
	}
	if len(hk.manual) != 1 {
		t.Fatalf("escalated job published %d observations, want 1", len(hk.manual))
	}
	if state, _ := ledgerState(t, a, "j"); state != "released" {
		t.Fatalf("escalated job quota state = %s, want released", state)
	}
}
