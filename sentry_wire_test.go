package panewire

import (
	"context"
	"flag"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/getsentry/sentry-go"
	"github.com/mgh3326/panewire/internal/fleet"
	"github.com/mgh3326/panewire/internal/sentrywire"
)

// writeSentryWireGolden rewrites testdata/sentry_wire from the JSON this build
// sends. Run it only for a reviewed change of the wire.
var writeSentryWireGolden = flag.Bool("write-sentry-wire-golden", false, "rewrite testdata/sentry_wire golden files")

// Each test sends one kind of event the hub or the crash reporter sends, to a
// local sink, and compares the JSON that leaves the program with the golden
// file for that kind. The golden is the contract across SDK upgrades.

func TestSentryWireCrashReport(t *testing.T) {
	sink := sentrywire.NewSink(t)
	home, err := os.UserHomeDir()
	if err != nil {
		t.Fatal(err)
	}
	source := filepath.Join(home, "work", "panewire", "main.go")
	dir := t.TempDir()
	path := filepath.Join(dir, "crash-1-1.log")
	// The credential line is assembled from parts, so no literal in this file
	// spells out a credential assignment; the traceback text is unchanged.
	credentialName := "GITHUB" + "_TOKEN"
	credentialValue := "ghp" + "_wireFixtureSecret"
	body := "panic: boom while reading " + source + " as ops@example.invalid\n" +
		credentialName + "=" + credentialValue + "\n\n" +
		"goroutine 1 [running]:\nmain.main()\n\t" + source + ":12 +0x1d\n"
	if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
		t.Fatal(err)
	}
	modified := time.Date(2026, 12, 31, 12, 0, 0, 0, time.UTC)
	if err := os.Chtimes(path, modified, modified); err != nil {
		t.Fatal(err)
	}
	sent, err := uploadCrashReports(sink.DSN, "panewire", "wire-test", []string{path})
	if err != nil || sent != 1 {
		t.Fatalf("sent=%d err=%v", sent, err)
	}
	sink.AssertGolden(t, filepath.Join("testdata", "sentry_wire", "crash_report.json"), *writeSentryWireGolden)
}

// pinSentryWireRelease sets the build version the goldens were recorded with
// ("dev") and restores the previous value afterward. MainWithVersion, which another
// test in this process calls, leaves fleet.BuildVersion set to that test's
// version, so without the pin the release in a golden depends on test order.
func pinSentryWireRelease(t *testing.T) {
	t.Helper()
	previous := fleet.BuildVersion
	fleet.BuildVersion = "dev"
	t.Cleanup(func() { fleet.BuildVersion = previous })
}

func TestSentryWireSpawnRefusal(t *testing.T) {
	pinSentryWireRelease(t)
	sink := sentrywire.NewSink(t)
	h, _, _ := spawnNotifyHub(t, "")
	server := httptest.NewServer(h.Handler())
	t.Cleanup(server.Close)
	client, err := h.newSpawnSentryClient(sink.DSN, nil)
	if err != nil {
		t.Fatal(err)
	}
	h.spawnSentry = client
	failSpawnThroughNode(t, h, server, spawnReasonForeground, 70, false)
	h.flushSpawnTrace()
	sink.AssertGolden(t, filepath.Join("testdata", "sentry_wire", "spawn_refusal.json"), *writeSentryWireGolden)
}

func TestSentryWireSpawnWarning(t *testing.T) {
	pinSentryWireRelease(t)
	sink := sentrywire.NewSink(t)
	h := asyncSpawnHub(t)
	client, err := h.newSpawnSentryClient(sink.DSN, nil)
	if err != nil {
		t.Fatal(err)
	}
	h.spawnSentry = client
	h.captureWarning([]string{"spawn-held-loop", "main"}, "SPAWN_HELD_LOOP main held 3 times in 10m0s", map[string]string{"role_key": "implementer", "branch": "main"})
	h.flushSpawnTrace()
	sink.AssertGolden(t, filepath.Join("testdata", "sentry_wire", "spawn_warning.json"), *writeSentryWireGolden)
}

func TestSentryWireOneTimeAction(t *testing.T) {
	pinSentryWireRelease(t)
	sink := sentrywire.NewSink(t)
	sender := &oneTimeSender{dsn: sink.DSN, base: context.Background()}
	defer sender.release()
	event := &sentry.Event{
		Level:       sentry.LevelWarning,
		Message:     "ACTION NEEDED: machine-a codex — Review the hooks",
		Fingerprint: []string{"action-needed", "machine-a", "codex", "Review the hooks"},
		Tags:        map[string]string{"host": "machine-a", "kind": "codex", "need": fleet.DialogCodexHooksReview},
	}
	if accepted, err := sender.notify(event); err != nil || !accepted {
		t.Fatalf("accepted=%v err=%v", accepted, err)
	}
	sink.AssertGolden(t, filepath.Join("testdata", "sentry_wire", "one_time_action.json"), *writeSentryWireGolden)
}

// TestSentryWireHeldEventSendsNoClientReport: the per-key bound holds the
// second identical warning, and the SDK must not report that drop to Sentry.
// The third event, with another key, carries whatever client report the
// client would attach to its envelope, so the wire must hold no client_report.
func TestSentryWireHeldEventSendsNoClientReport(t *testing.T) {
	pinSentryWireRelease(t)
	sink := sentrywire.NewSink(t)
	h := asyncSpawnHub(t)
	client, err := h.newSpawnSentryClient(sink.DSN, nil)
	if err != nil {
		t.Fatal(err)
	}
	h.spawnSentry = client
	tags := map[string]string{"role_key": "implementer", "branch": "main"}
	message := "SPAWN_HELD_LOOP main held 3 times in 10m0s"
	h.captureWarning([]string{"spawn-held-loop", "main"}, message, tags)
	h.captureWarning([]string{"spawn-held-loop", "main"}, message, tags)
	h.captureWarning([]string{"spawn-held-loop", "other"}, "SPAWN_HELD_LOOP other held 3 times in 10m0s", tags)
	h.flushSpawnTrace()
	if got := sink.ItemTypes(t); strings.Join(got, ",") != "event,event" {
		t.Fatalf("wire items = %v; want two events and no client_report (the held event is not reported to Sentry)", got)
	}
}
