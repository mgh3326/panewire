package fleet

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/getsentry/sentry-go"

	"github.com/mgh3326/panewire/internal/durable"
	"github.com/mgh3326/panewire/internal/filelock"
	"github.com/mgh3326/panewire/internal/sentrybound"
)

// Warning-level Sentry reports from the node-side lifecycle paths. Only
// findings that would otherwise leave no trace take this path; the crash
// reporter's fatal-only budget and the hub's spawn client are untouched.
// The DSN is the same variable crash reporting uses, so a node without crash
// reporting sends nothing.

const sentryWarningDSNEnv = "SENTRY_DSN_PANEWIRE"

const sentryWarningFlush = 2 * time.Second

// The node's warning bound lives beside its other state because each
// `panewire done` / `_watch` call is a short-lived process: an in-memory bound
// would reset on every warning.
const (
	sentryWarningBoundFile     = "sentry-warning-bound.json"
	sentryWarningBoundLockFile = "sentry-warning-bound.lock"
	sentryWarningBoundLockWait = 2 * time.Second
)

func (a *App) captureSentryWarning(fingerprint []string, message string, tags map[string]string) {
	dsn := strings.TrimSpace(os.Getenv(sentryWarningDSNEnv))
	if a.SentryWarning == nil && dsn == "" {
		return
	}
	send, heldBack := a.sentryWarningAllowed(sentrybound.Key(fingerprint, message))
	if !send {
		return
	}
	if heldBack > 0 {
		tags = sentryWarningTagsWithHeldBack(tags, heldBack)
	}
	if a.SentryWarning != nil {
		a.SentryWarning(fingerprint, message, tags)
		return
	}
	client, err := sentry.NewClient(sentry.ClientOptions{
		Dsn:            dsn,
		Release:        "panewire@" + BuildVersion,
		Environment:    "fleet",
		ServerName:     "panewire-node",
		SendDefaultPII: false,
		BeforeSend:     sentrybound.ScrubEvent,
		// The legacy transport: the telemetry buffer is the default since
		// sentry-go 0.46. No client reports: they would add items the wire
		// never carried before sentry-go 0.50.
		DisableTelemetryBuffer: true,
		DisableClientReports:   true,
	})
	if err != nil {
		return
	}
	hub := sentry.NewHub(client, sentry.NewScope())
	hub.CaptureEvent(&sentry.Event{Level: sentry.LevelWarning, Message: message, Fingerprint: fingerprint, Tags: tags})
	client.Flush(sentryWarningFlush)
	// Close after Flush, as the SDK documents: each client starts background
	// workers that only Close stops.
	client.Close()
}

// sentryWarningBoundWrite publishes the state file; tests substitute a failing
// writer to exercise the fail-open path.
var sentryWarningBoundWrite = durable.ReplaceFileAtomically

// sentryWarningAllowed consults the node's file-backed bound for key. It
// takes the sibling exclusive lock so concurrent processes read-modify-write
// the state one at a time. The lock wait is bounded by wall time; a lock that
// cannot be taken within the wait refuses the send, because a lost warning is
// acceptable and a flood is not. A lock file that cannot be opened or created
// (read-only or inaccessible state dir) fails open: the warning is sent
// unbounded, like an empty StateDir. An unreadable, corrupt or invalid state
// file (including one with more than sentrybound.MaxKeys keys) is treated as
// empty and rewritten, so delivery fails open. When the App has no local state
// directory (a.stateDir() is empty), nothing can be persisted: the warning is
// sent unbounded, as it was before the bound existed.
func (a *App) sentryWarningAllowed(key string) (send bool, heldBack int) {
	dir := a.stateDir()
	if dir == "" {
		return true, 0
	}
	if err := os.MkdirAll(dir, 0700); err != nil {
		return true, 0
	}
	ctx, cancel := context.WithTimeout(context.Background(), sentryWarningBoundLockWait)
	defer cancel()
	release, err := filelock.Acquire(ctx, filepath.Join(dir, sentryWarningBoundLockFile))
	if err != nil {
		if errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled) {
			return false, 0
		}
		return true, 0
	}
	defer release()

	statePath := filepath.Join(dir, sentryWarningBoundFile)
	state := sentrybound.State{}
	if data, err := os.ReadFile(statePath); err == nil {
		if json.Unmarshal(data, &state) != nil || !sentryWarningBoundStateValid(state) {
			state = sentrybound.State{}
		}
	}
	now := a.Now
	if now == nil {
		now = time.Now
	}
	send, heldBack = state.Decide(key, now())
	out, err := json.Marshal(state)
	if err != nil {
		return true, 0
	}
	if err := sentryWarningBoundWrite(statePath, ".sentry-warning-bound-*", out, 0600); err != nil {
		// Delivery fails open: if the state could not be recorded, the event is
		// still sent and carries no held_back count it cannot persist.
		return true, 0
	}
	return send, heldBack
}

// sentryWarningBoundStateValid rejects decoded entries that would panic
// Decide, such as a JSON null in the keys map, and a map larger than the
// persisted key cap.
func sentryWarningBoundStateValid(state sentrybound.State) bool {
	if len(state.Keys) > sentrybound.MaxKeys {
		return false
	}
	for _, entry := range state.Keys {
		if entry == nil {
			return false
		}
	}
	return true
}

func sentryWarningTagsWithHeldBack(tags map[string]string, heldBack int) map[string]string {
	next := make(map[string]string, len(tags)+1)
	for k, v := range tags {
		next[k] = v
	}
	next["held_back"] = strconv.Itoa(heldBack)
	return next
}
