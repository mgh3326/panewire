package fleet

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"
)

func listing(lines string) ProcessLister {
	return func(context.Context) ([]byte, error) { return []byte(lines), nil }
}

// holdLock takes name in dir for the test's life, as a running process would.
func holdLock(t *testing.T, dir, name string) {
	t.Helper()
	if e := os.MkdirAll(dir, 0o700); e != nil {
		t.Fatal(e)
	}
	f, e := os.OpenFile(filepath.Join(dir, name), os.O_CREATE|os.O_RDWR, 0o600)
	if e != nil {
		t.Fatal(e)
	}
	t.Cleanup(func() { f.Close() })
	if !tryLock(f) {
		t.Fatalf("%s already held", name)
	}
}

// Every live `_watch <job>` process under the jobs root must be the job's
// aware watcher: it holds the v2 hub-close lock, which only this binary
// takes and which lives exactly as long as its process.
func TestHubCloseWatchersReady_t4652(t *testing.T) {
	jobs := t.TempDir()
	holdLock(t, filepath.Join(jobs, "job-a"), jobWatchLock)
	holdLock(t, filepath.Join(jobs, "job-a"), hubCloseWatchLock)
	holdLock(t, filepath.Join(jobs, "job-v1"), jobWatchLock)
	holdLock(t, filepath.Join(jobs, "job-v1"), hubCloseWatchLockV1)
	holdLock(t, filepath.Join(jobs, "job-old"), jobWatchLock)
	if e := os.MkdirAll(filepath.Join(jobs, "job-gone"), 0o700); e != nil {
		t.Fatal(e)
	}
	for name, test := range map[string]struct {
		ps   string
		want bool
	}{
		"aware watcher":           {"  101 /usr/local/bin/panewire _watch job-a --rearmed\n", true},
		"renamed binary, aware":   {"  102 /usr/local/bin/panewire.prev _watch job-a\n", true},
		"v1 watcher":              {"  202 /old/panewire _watch job-v1\n", false},
		"older watcher":           {"  203 /old/panewire _watch job-old\n", false},
		"_watch holding no lock":  {"  204 /old/panewire _watch job-gone\n", false},
		"another root's job":      {"  404 /usr/local/bin/panewire _watch job-zz\n", true},
		"no watchers":             {"  1 /sbin/init\n", true},
		"unrelated _watch string": {"  505 vim _watch\n", true},
	} {
		got, err := HubCloseWatchersReady(context.Background(), jobs, listing(test.ps))
		if err != nil || got != test.want {
			t.Errorf("%s: ready=%v err=%v, want %v", name, got, err, test.want)
		}
	}
}

// A running watcher of this binary holds the v2 lock: the probe reads it as
// aware while it runs, and as no watcher once it ended.
func TestWatcherHoldsTheV2Lock_t4632(t *testing.T) {
	a, _ := hubCloseFixture(t)
	dir := filepath.Join(a.Jobs, "j")
	sleep := a.Sleep
	seen := false
	a.Sleep = func(ctx context.Context, d time.Duration) error {
		if w, e := ProbeHubCloseWatcher(dir); e == nil && w == HubCloseWatcherAware {
			seen = true
		}
		return sleep(ctx, d)
	}
	if e := a.watch(context.Background(), []string{"j"}); e != nil {
		t.Fatal(e)
	}
	if !seen {
		t.Fatal("watcher not aware while it ran")
	}
	if w, e := ProbeHubCloseWatcher(dir); e != nil || w != HubCloseWatcherNone {
		t.Fatalf("after the watcher: %v %v, want none", w, e)
	}
}

// The node's fence keeps every watcher out: a watcher started while it is
// held exits at once and writes nothing; once released one runs.
func TestFenceKeepsWatchersOut_t4632(t *testing.T) {
	a, _ := hubCloseFixture(t)
	dir := filepath.Join(a.Jobs, "j")
	release, ok, err := FenceWatchers(dir)
	if err != nil || !ok {
		t.Fatalf("fence: ok=%v err=%v", ok, err)
	}
	before := len(eventKinds(t, a))
	if e := a.watch(context.Background(), []string{"j"}); e != nil {
		t.Fatal(e)
	}
	if after := len(eventKinds(t, a)); after != before {
		t.Fatalf("fenced watcher wrote %d events", after-before)
	}
	if _, ok2, _ := FenceWatchers(dir); ok2 {
		t.Fatal("a second fence was taken while the first is held")
	}
	release()
	if w, e := ProbeHubCloseWatcher(dir); e != nil || w != HubCloseWatcherNone {
		t.Fatalf("after release: %v %v", w, e)
	}
}

// A listing the scanner cannot read to its end (a line over its limit) is not
// ready: the rest of the processes were never checked.
func TestHubCloseWatchersReadyFailsClosedOnAScanError_t4652(t *testing.T) {
	long := "  1 /bin/sh " + strings.Repeat("x", 2<<20) + "\n  202 /old/panewire _watch job-a\n"
	got, err := HubCloseWatchersReady(context.Background(), t.TempDir(), listing(long))
	if got || err == nil {
		t.Fatalf("ready=%v err=%v, want not ready with an error", got, err)
	}
}

// Advertising refuses without the barrier record.
func TestAdvertiseNeedsTheBarrier_t4632(t *testing.T) {
	if e := AdvertiseCloseOps(t.TempDir(), time.Now()); e != ErrCloseOpsNoBarrier {
		t.Fatalf("advertise without the barrier: %v", e)
	}
}

// The barrier is not ready without its record, even with no older process.
func TestCloseOpsReadyNeedsTheBarrier_t4632(t *testing.T) {
	jobs := t.TempDir()
	clean := listing("  1 /sbin/init\n")
	if CloseOpsReady(context.Background(), jobs, clean) {
		t.Fatal("ready without the barrier record")
	}
	if e := EnableCloseOps(context.Background(), jobs, listing("  9 /old/panewire _watch "+filepath.Base(t.TempDir())+"\n"), time.Now()); e != nil {
		t.Fatalf("a watcher of another root blocked the barrier: %v", e)
	}
	if CloseOpsReady(context.Background(), jobs, clean) {
		t.Fatal("ready after the barrier alone: advertising is off by default")
	}
	if e := AdvertiseCloseOps(jobs, time.Now()); e != nil {
		t.Fatal(e)
	}
	if !CloseOpsReady(context.Background(), jobs, clean) {
		t.Fatal("not ready after the barrier and the advertise step")
	}
}

func TestCloseOpsReadinessReasons_t9235(t *testing.T) {
	ctx := context.Background()
	jobs := t.TempDir()
	clean := listing("  1 /sbin/init\n")
	if ready, reason := CloseOpsReadiness(ctx, jobs, clean); ready || reason != "no_enabled_file" {
		t.Fatalf("readiness=(%v,%q), want no_enabled_file", ready, reason)
	}
	if err := os.WriteFile(filepath.Join(jobs, closeOpsEnabledFile), []byte("enabled"), 0o600); err != nil {
		t.Fatal(err)
	}
	if ready, reason := CloseOpsReadiness(ctx, jobs, clean); ready || reason != "no_advertise_file" {
		t.Fatalf("readiness=(%v,%q), want no_advertise_file", ready, reason)
	}
	if err := os.WriteFile(filepath.Join(jobs, closeOpsAdvertiseFile), []byte("advertised"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(jobs, closeOpsDrainingFile), []byte("draining"), 0o600); err != nil {
		t.Fatal(err)
	}
	if ready, reason := CloseOpsReadiness(ctx, jobs, clean); ready || reason != "draining" {
		t.Fatalf("readiness=(%v,%q), want draining", ready, reason)
	}
	if err := os.Remove(filepath.Join(jobs, closeOpsDrainingFile)); err != nil {
		t.Fatal(err)
	}
	listErr := errors.New("ps unavailable")
	if ready, reason := CloseOpsReadiness(ctx, jobs, func(context.Context) ([]byte, error) { return nil, listErr }); ready || reason != "listing_failed: ps unavailable" {
		t.Fatalf("readiness=(%v,%q), want listing_failed detail", ready, reason)
	}
	if err := os.Mkdir(filepath.Join(jobs, "job-old"), 0o700); err != nil {
		t.Fatal(err)
	}
	holdLock(t, filepath.Join(jobs, "job-old"), jobWatchLock)
	oldWatcher := listing("  202 /old/panewire _watch job-old\n")
	if ready, reason := CloseOpsReadiness(ctx, jobs, oldWatcher); ready || reason != "watcher_not_aware job=job-old state=incompatible" {
		t.Fatalf("readiness=(%v,%q), want watcher_not_aware detail", ready, reason)
	}
	if err := os.Mkdir(filepath.Join(jobs, "job-bad-lock"), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(filepath.Join(jobs, "job-bad-lock", hubCloseWatchLock), 0o700); err != nil {
		t.Fatal(err)
	}
	badLock := listing("  203 /old/panewire _watch job-bad-lock\n")
	if ready, reason := CloseOpsReadiness(ctx, jobs, badLock); ready || !strings.HasPrefix(reason, "lock_unreadable job=job-bad-lock:") {
		t.Fatalf("readiness=(%v,%q), want lock_unreadable detail", ready, reason)
	}
}

func TestCloseOpsReadinessReportsDrainProbeFailure_t9247(t *testing.T) {
	probeErr := syscall.EACCES
	ready, reason := closeOpsReadiness(context.Background(), t.TempDir(), listing("  1 /sbin/init\n"), func(jobs string) (bool, error) {
		return closeOpsDrainingWithStat(jobs, func(string) (os.FileInfo, error) {
			return nil, probeErr
		})
	})
	if ready || reason != "drain_probe_failed: permission denied" {
		t.Fatalf("readiness=(%v,%q), want drain_probe_failed with filesystem detail", ready, reason)
	}
}
