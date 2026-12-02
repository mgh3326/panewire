package panewire

import (
	"context"
	"log/slog"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"
)

// releaseFenceRecorder keeps every record the default slog logger receives.
type releaseFenceRecorder struct {
	mu      sync.Mutex
	records []map[string]any
}

func (r *releaseFenceRecorder) Enabled(context.Context, slog.Level) bool { return true }

func (r *releaseFenceRecorder) Handle(_ context.Context, record slog.Record) error {
	attrs := map[string]any{"msg": record.Message, "level": record.Level}
	record.Attrs(func(a slog.Attr) bool {
		attrs[a.Key] = a.Value.Any()
		return true
	})
	r.mu.Lock()
	defer r.mu.Unlock()
	r.records = append(r.records, attrs)
	return nil
}

func (r *releaseFenceRecorder) WithAttrs([]slog.Attr) slog.Handler { return r }
func (r *releaseFenceRecorder) WithGroup(string) slog.Handler      { return r }

// count returns how many refusal warnings were logged, and the last one.
func (r *releaseFenceRecorder) count() (int, map[string]any) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.records), r.lastRecord()
}

func (r *releaseFenceRecorder) lastRecord() map[string]any {
	if len(r.records) == 0 {
		return nil
	}
	return r.records[len(r.records)-1]
}

func installReleaseFenceRecorder(t *testing.T) *releaseFenceRecorder {
	t.Helper()
	recorder := &releaseFenceRecorder{}
	previous := slog.Default()
	slog.SetDefault(slog.New(recorder))
	t.Cleanup(func() { slog.SetDefault(previous) })
	return recorder
}

// The refusal warning names each reason once; a repeat inside the interval
// logs nothing, and the next one after the interval logs again.
func TestReleaseSpawnRefusalWarnsOncePerReasonPerInterval(t *testing.T) {
	w := newReleaseHandoffWorld(t)
	t.Setenv(nodeReleaseConfigEnv, w.profile)
	recorder := installReleaseFenceRecorder(t)
	clock := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	refusals := &releaseFenceLog{now: func() time.Time { return clock }}
	intent := w.intent
	intent.Phase = releasePrepared
	if err := w.store.writeHostIntent(intent); err != nil {
		t.Fatal(err)
	}

	admit := func() {
		t.Helper()
		release, retry := releaseSpawnAdmissionLogged(refusals)
		if release != nil || retry == 0 {
			t.Fatalf("prepared journal admitted a launch: retry=%v", retry)
		}
	}
	admit()
	if n, last := recorder.count(); n != 1 || last["reason"] != "journal phase prepared" ||
		last["phase"] != releasePrepared || last["attempt"] != intent.Grant.Order.Attempt {
		t.Fatalf("first refusal logged %d records, last %v", n, last)
	}
	admit()
	clock = clock.Add(releaseFenceWarnInterval - time.Second)
	admit()
	if n, _ := recorder.count(); n != 1 {
		t.Fatalf("refusal inside the interval logged again: %d records", n)
	}
	clock = clock.Add(time.Second)
	admit()
	if n, _ := recorder.count(); n != 2 {
		t.Fatalf("refusal after the interval logged %d records, want 2", n)
	}

	// Each distinct reason has its own interval, so a new reason logs at once.
	if err := os.WriteFile(filepath.Join(w.store.releaseDir(), releaseHostIntentFile), []byte("{"), 0600); err != nil {
		t.Fatal(err)
	}
	admit()
	if n, last := recorder.count(); n != 3 || last["reason"] != "journal unreadable" || last["err"] == nil {
		t.Fatalf("unreadable journal logged %d records, last %v", n, last)
	}
}

// Each failure path that refuses a launch names its own reason with the error.
func TestReleaseSpawnRefusalNamesEachFailure(t *testing.T) {
	for name, setup := range map[string]func(*testing.T, *releaseHandoffWorld) (reason string){
		"config": func(t *testing.T, w *releaseHandoffWorld) string {
			t.Setenv(nodeReleaseConfigEnv, "relative-profile.json")
			return "config"
		},
		"fence": func(t *testing.T, w *releaseHandoffWorld) string {
			t.Setenv(nodeReleaseConfigEnv, w.profile)
			hold, err := lockReleaseSpawnFence(w.store.releaseDir(), true)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(hold)
			return "fence"
		},
	} {
		t.Run(name, func(t *testing.T) {
			w := newReleaseHandoffWorld(t)
			reason := setup(t, w)
			recorder := installReleaseFenceRecorder(t)
			refusals := &releaseFenceLog{now: time.Now}
			if release, _ := releaseSpawnAdmissionLogged(refusals); release != nil {
				release()
				t.Fatal("refused path admitted a launch")
			}
			if n, last := recorder.count(); n != 1 || last["reason"] != reason || last["err"] == nil {
				t.Fatalf("%s refusal logged %d records, last %v", reason, n, last)
			}
		})
	}
}

// With no enrollment the hook admits every launch and logs nothing.
func TestReleaseSpawnDefaultConfigLogsNothing(t *testing.T) {
	t.Setenv(nodeReleaseConfigEnv, "")
	recorder := installReleaseFenceRecorder(t)
	refusals := &releaseFenceLog{now: time.Now}
	for range 3 {
		release, retry := releaseSpawnAdmissionLogged(refusals)
		if release == nil || retry != 0 {
			t.Fatalf("default node refused a launch: retry=%v", retry)
		}
		release()
	}
	if n, last := recorder.count(); n != 0 {
		t.Fatalf("default config logged %d records, last %v", n, last)
	}
}
