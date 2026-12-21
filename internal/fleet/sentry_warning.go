package fleet

import (
	"context"
	"encoding/json"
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
		BeforeSend:     scrubNodeSentryEvent,
	})
	if err != nil {
		return
	}
	hub := sentry.NewHub(client, sentry.NewScope())
	hub.CaptureEvent(&sentry.Event{Level: sentry.LevelWarning, Message: message, Fingerprint: fingerprint, Tags: tags})
	client.Flush(sentryWarningFlush)
}

// sentryWarningAllowed consults the node's file-backed bound for key. It
// takes the sibling exclusive lock so concurrent processes read-modify-write
// the state one at a time. The lock wait is bounded by wall time; a lock that
// cannot be taken within the wait refuses the send, because a lost warning is
// acceptable and a flood is not. An unreadable or corrupt state file is
// treated as empty and rewritten, so delivery fails open. An empty (or
// relative) StateDir has nowhere to persist the bound: the warning is sent
// unbounded, as it was before the bound existed.
func (a *App) sentryWarningAllowed(key string) (send bool, heldBack int) {
	if a.StateDir == "" || !filepath.IsAbs(a.StateDir) {
		return true, 0
	}
	dir := a.StateDir
	if err := os.MkdirAll(dir, 0700); err != nil {
		return true, 0
	}
	ctx, cancel := context.WithTimeout(context.Background(), sentryWarningBoundLockWait)
	defer cancel()
	release, err := filelock.Acquire(ctx, filepath.Join(dir, sentryWarningBoundLockFile))
	if err != nil {
		return false, 0
	}
	defer release()

	statePath := filepath.Join(dir, sentryWarningBoundFile)
	var state sentrybound.State
	if data, err := os.ReadFile(statePath); err == nil {
		if json.Unmarshal(data, &state) != nil {
			state = sentrybound.State{}
		}
	} else {
		state = sentrybound.State{}
	}
	now := a.Now
	if now == nil {
		now = time.Now
	}
	send, heldBack = state.Decide(key, now())
	if out, err := json.Marshal(state); err == nil {
		// Delivery fails open: a state write that fails still sends this event.
		_ = durable.ReplaceFileAtomically(statePath, ".sentry-warning-bound-*", out, 0600)
	}
	return send, heldBack
}

func sentryWarningTagsWithHeldBack(tags map[string]string, heldBack int) map[string]string {
	next := make(map[string]string, len(tags)+1)
	for k, v := range tags {
		next[k] = v
	}
	next["held_back"] = strconv.Itoa(heldBack)
	return next
}

// scrubNodeSentryEvent drops the fields that can identify a user or request.
func scrubNodeSentryEvent(event *sentry.Event, _ *sentry.EventHint) *sentry.Event {
	event.User = sentry.User{}
	event.Request = nil
	event.Breadcrumbs = nil
	return event
}
