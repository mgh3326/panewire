package fleet

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/mgh3326/panewire/internal/filelock"
	"github.com/mgh3326/panewire/internal/sentrybound"
)

type sentryWarningCall struct {
	fingerprint []string
	message     string
	tags        map[string]string
}

type sentryWarningRecorder struct {
	mu    sync.Mutex
	calls []sentryWarningCall
}

func (r *sentryWarningRecorder) hook(fingerprint []string, message string, tags map[string]string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	copied := make(map[string]string, len(tags))
	for k, v := range tags {
		copied[k] = v
	}
	r.calls = append(r.calls, sentryWarningCall{fingerprint: fingerprint, message: message, tags: copied})
}

func (r *sentryWarningRecorder) snapshot() []sentryWarningCall {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]sentryWarningCall(nil), r.calls...)
}

func sentryWarningBoundApp(stateDir string, now func() time.Time, rec *sentryWarningRecorder) *App {
	a := &App{StateDir: stateDir, Now: now}
	a.SentryWarning = rec.hook
	return a
}

var sentryBoundInstant = time.Date(2026, 12, 20, 9, 0, 0, 0, time.UTC)

func TestSentryWarningBoundIsSharedAcrossAppsInOneStateDir(t *testing.T) {
	dir := t.TempDir()
	clock := sentryBoundInstant
	now := func() time.Time { return clock }
	first, second := &sentryWarningRecorder{}, &sentryWarningRecorder{}
	a1 := sentryWarningBoundApp(dir, now, first)
	a2 := sentryWarningBoundApp(dir, now, second)

	a1.captureSentryWarning([]string{"job-result-conflict"}, "JOB_RESULT_CONFLICT j", nil)
	a2.captureSentryWarning([]string{"job-result-conflict"}, "JOB_RESULT_CONFLICT j", nil)

	if got := len(first.snapshot()); got != 1 {
		t.Fatalf("first app sent %d warnings, want 1", got)
	}
	if got := len(second.snapshot()); got != 0 {
		t.Fatalf("second app sent %d warnings inside the window, want 0", got)
	}
}

func TestSentryWarningBoundSendsHeldBackCountAfterWindow(t *testing.T) {
	dir := t.TempDir()
	clock := sentryBoundInstant
	rec := &sentryWarningRecorder{}
	a := sentryWarningBoundApp(dir, func() time.Time { return clock }, rec)
	fp := []string{"job-result-conflict"}

	a.captureSentryWarning(fp, "JOB_RESULT_CONFLICT j", nil)
	a.captureSentryWarning(fp, "JOB_RESULT_CONFLICT j", nil)
	if got := len(rec.snapshot()); got != 1 {
		t.Fatalf("sent %d warnings inside the window, want 1", got)
	}

	clock = clock.Add(sentrybound.Window)
	a.captureSentryWarning(fp, "JOB_RESULT_CONFLICT j", map[string]string{"job": "j"})

	calls := rec.snapshot()
	if len(calls) != 2 {
		t.Fatalf("sent %d warnings after the window, want 2", len(calls))
	}
	if _, ok := calls[0].tags["held_back"]; ok {
		t.Fatalf("first warning carries held_back: %v", calls[0].tags)
	}
	if got := calls[1].tags["held_back"]; got != "1" {
		t.Fatalf("next warning held_back=%q, want 1 (tags=%v)", got, calls[1].tags)
	}
	if got := calls[1].tags["job"]; got != "j" {
		t.Fatalf("next warning lost caller tags: %v", calls[1].tags)
	}
}

func TestSentryWarningBoundKeysAreIndependent(t *testing.T) {
	dir := t.TempDir()
	clock := sentryBoundInstant
	rec := &sentryWarningRecorder{}
	a := sentryWarningBoundApp(dir, func() time.Time { return clock }, rec)

	a.captureSentryWarning([]string{"key-a"}, "a", nil)
	a.captureSentryWarning([]string{"key-a"}, "a", nil)
	a.captureSentryWarning([]string{"key-b"}, "b", nil)
	a.captureSentryWarning([]string{"key-b"}, "b", nil)

	calls := rec.snapshot()
	if len(calls) != 2 {
		t.Fatalf("sent %d warnings for two independent keys, want 2", len(calls))
	}
	if calls[0].fingerprint[0] != "key-a" || calls[1].fingerprint[0] != "key-b" {
		t.Fatalf("sent keys=%v,%v, want key-a then key-b", calls[0].fingerprint, calls[1].fingerprint)
	}
}

func TestSentryWarningBoundReplacesCorruptStateAndSends(t *testing.T) {
	dir := t.TempDir()
	statePath := filepath.Join(dir, sentryWarningBoundFile)
	if err := os.WriteFile(statePath, []byte("{corrupt"), 0600); err != nil {
		t.Fatal(err)
	}
	clock := sentryBoundInstant
	rec := &sentryWarningRecorder{}
	a := sentryWarningBoundApp(dir, func() time.Time { return clock }, rec)

	a.captureSentryWarning([]string{"job-result-conflict"}, "conflict", nil)
	if got := len(rec.snapshot()); got != 1 {
		t.Fatalf("corrupt state suppressed the warning: sent %d, want 1", got)
	}
	data, err := os.ReadFile(statePath)
	if err != nil {
		t.Fatal(err)
	}
	var state sentrybound.State
	if err := json.Unmarshal(data, &state); err != nil {
		t.Fatalf("rewritten state is not valid JSON: %v (state=%q)", err, data)
	}
	if _, ok := state.Keys["job-result-conflict"]; !ok {
		t.Fatalf("rewritten state lost the sent key: %+v", state)
	}
	a.captureSentryWarning([]string{"job-result-conflict"}, "conflict", nil)
	if got := len(rec.snapshot()); got != 1 {
		t.Fatalf("rewritten bound did not hold the next warning: sent %d, want 1", got)
	}
}

func TestSentryWarningBoundHeldLockRefusesSend(t *testing.T) {
	dir := t.TempDir()
	release, err := filelock.Acquire(context.Background(), filepath.Join(dir, sentryWarningBoundLockFile))
	if err != nil {
		t.Fatal(err)
	}
	defer release()
	rec := &sentryWarningRecorder{}
	a := sentryWarningBoundApp(dir, func() time.Time { return sentryBoundInstant }, rec)

	started := time.Now()
	a.captureSentryWarning([]string{"job-result-conflict"}, "conflict", nil)
	elapsed := time.Since(started)

	if got := len(rec.snapshot()); got != 0 {
		t.Fatalf("held lock sent %d warnings, want 0", got)
	}
	if elapsed < sentryWarningBoundLockWait-250*time.Millisecond || elapsed > sentryWarningBoundLockWait+3*time.Second {
		t.Fatalf("held-lock call returned after %s, want about %s", elapsed, sentryWarningBoundLockWait)
	}
}

func TestSentryWarningBoundReadOnlyStateDirFailsOpen(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("running as root can create files in a read-only directory")
	}
	dir := t.TempDir()
	if err := os.Chmod(dir, 0500); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Chmod(dir, 0700) })
	rec := &sentryWarningRecorder{}
	a := sentryWarningBoundApp(dir, func() time.Time { return sentryBoundInstant }, rec)

	a.captureSentryWarning([]string{"job-result-conflict"}, "conflict", nil)

	if got := len(rec.snapshot()); got != 1 {
		t.Fatalf("read-only state dir suppressed the warning: sent %d, want 1", got)
	}
}

func TestSentryWarningBoundStateFileModeIs0600(t *testing.T) {
	dir := t.TempDir()
	statePath := filepath.Join(dir, sentryWarningBoundFile)
	if err := os.WriteFile(statePath, []byte("{}"), 0644); err != nil {
		t.Fatal(err)
	}
	rec := &sentryWarningRecorder{}
	a := sentryWarningBoundApp(dir, func() time.Time { return sentryBoundInstant }, rec)

	a.captureSentryWarning([]string{"job-result-conflict"}, "conflict", nil)
	info, err := os.Stat(statePath)
	if err != nil {
		t.Fatal(err)
	}
	if got := info.Mode().Perm(); got != 0600 {
		t.Fatalf("state file mode=%o, want 0600", got)
	}
}

func TestSentryWarningBoundConcurrentAppsSendExactlyOne(t *testing.T) {
	dir := t.TempDir()
	rec := &sentryWarningRecorder{}
	const n = 16
	start := make(chan struct{})
	var wg sync.WaitGroup
	for range n {
		a := sentryWarningBoundApp(dir, func() time.Time { return sentryBoundInstant }, rec)
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			a.captureSentryWarning([]string{"job-result-conflict"}, "conflict", nil)
		}()
	}
	close(start)
	wg.Wait()

	if got := len(rec.snapshot()); got != 1 {
		t.Fatalf("%d concurrent apps sent %d warnings for one key, want exactly 1", n, got)
	}
}

func TestSentryWarningBoundUsesHomeStateDirWhenStateDirEmpty(t *testing.T) {
	home := t.TempDir()
	t.Setenv("HOME", home)
	t.Setenv("XDG_STATE_HOME", "")
	clock := sentryBoundInstant
	rec := &sentryWarningRecorder{}
	a := &App{Home: home, Now: func() time.Time { return clock }}
	a.SentryWarning = rec.hook

	a.captureSentryWarning([]string{"job-result-conflict"}, "first", nil)
	a.captureSentryWarning([]string{"job-result-conflict"}, "second", nil)

	if got := len(rec.snapshot()); got != 1 {
		t.Fatalf("sent %d warnings with an empty StateDir and absolute Home, want 1", got)
	}
	statePath := filepath.Join(home, ".local", "state", "panewire", sentryWarningBoundFile)
	if _, err := os.Stat(statePath); err != nil {
		t.Fatalf("bound state not written under Home state dir: %v", err)
	}
}

func TestSentryWarningBoundReplacesStateWithNullEntry(t *testing.T) {
	dir := t.TempDir()
	statePath := filepath.Join(dir, sentryWarningBoundFile)
	if err := os.WriteFile(statePath, []byte(`{"keys":{"job-result-conflict":null}}`), 0600); err != nil {
		t.Fatal(err)
	}
	rec := &sentryWarningRecorder{}
	a := sentryWarningBoundApp(dir, func() time.Time { return sentryBoundInstant }, rec)

	a.captureSentryWarning([]string{"job-result-conflict"}, "conflict", nil)
	if got := len(rec.snapshot()); got != 1 {
		t.Fatalf("null state entry suppressed the warning: sent %d, want 1", got)
	}
	data, err := os.ReadFile(statePath)
	if err != nil {
		t.Fatal(err)
	}
	var state sentrybound.State
	if err := json.Unmarshal(data, &state); err != nil {
		t.Fatalf("rewritten state is not valid JSON: %v (state=%q)", err, data)
	}
	if state.Keys["job-result-conflict"] == nil {
		t.Fatalf("rewritten state still has null entries: %s", data)
	}
	a.captureSentryWarning([]string{"job-result-conflict"}, "conflict", nil)
	if got := len(rec.snapshot()); got != 1 {
		t.Fatalf("rewritten bound did not hold the next warning: sent %d, want 1", got)
	}
}

func TestSentryWarningBoundReplacesOversizedStateAndSends(t *testing.T) {
	dir := t.TempDir()
	statePath := filepath.Join(dir, sentryWarningBoundFile)
	keys := make(map[string]*sentrybound.KeyState, sentrybound.MaxKeys+1)
	for i := range sentrybound.MaxKeys + 1 {
		keys[fmt.Sprintf("key-%d", i)] = &sentrybound.KeyState{SentAt: sentryBoundInstant}
	}
	data, err := json.Marshal(sentrybound.State{Keys: keys, Uses: sentrybound.MaxKeys + 1})
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(statePath, data, 0600); err != nil {
		t.Fatal(err)
	}
	rec := &sentryWarningRecorder{}
	a := sentryWarningBoundApp(dir, func() time.Time { return sentryBoundInstant }, rec)

	a.captureSentryWarning([]string{"job-result-conflict"}, "conflict", nil)
	if got := len(rec.snapshot()); got != 1 {
		t.Fatalf("oversized state suppressed the warning: sent %d, want 1", got)
	}
	data, err = os.ReadFile(statePath)
	if err != nil {
		t.Fatal(err)
	}
	var state sentrybound.State
	if err := json.Unmarshal(data, &state); err != nil {
		t.Fatalf("rewritten state is not valid JSON: %v (state=%q)", err, data)
	}
	if len(state.Keys) != 1 {
		t.Fatalf("rewritten state has %d keys, want only the new key (state=%s)", len(state.Keys), data)
	}
	if _, ok := state.Keys["job-result-conflict"]; !ok {
		t.Fatalf("rewritten state lost the sent key: %s", data)
	}
	a.captureSentryWarning([]string{"job-result-conflict"}, "conflict", nil)
	if got := len(rec.snapshot()); got != 1 {
		t.Fatalf("rewritten bound did not hold the next warning: sent %d, want 1", got)
	}
}

func TestSentryWarningBoundWriteFailureStillSends(t *testing.T) {
	dir := t.TempDir()
	clock := sentryBoundInstant
	rec := &sentryWarningRecorder{}
	a := sentryWarningBoundApp(dir, func() time.Time { return clock }, rec)
	fp := []string{"job-result-conflict"}

	a.captureSentryWarning(fp, "conflict", nil)
	if got := len(rec.snapshot()); got != 1 {
		t.Fatalf("first warning sent %d, want 1", got)
	}
	original := sentryWarningBoundWrite
	sentryWarningBoundWrite = func(string, string, []byte, os.FileMode) error {
		return errors.New("disk full")
	}
	t.Cleanup(func() { sentryWarningBoundWrite = original })

	a.captureSentryWarning(fp, "conflict", nil)
	calls := rec.snapshot()
	if len(calls) != 2 {
		t.Fatalf("failed state write dropped the warning: sent %d, want 2", len(calls))
	}
	if got := calls[1].tags["held_back"]; got != "" {
		t.Fatalf("failed state write carried held_back=%q, want none", got)
	}
}
