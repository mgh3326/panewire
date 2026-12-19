package fleet

import (
	"os"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/getsentry/sentry-go"
	"github.com/mgh3326/panewire/internal/sentrybound"
)

// Warning-level Sentry reports from the node-side lifecycle paths. Only
// findings that would otherwise leave no trace take this path; the crash
// reporter's fatal-only budget and the hub's spawn client are untouched.
// The DSN is the same variable crash reporting uses, so a node without crash
// reporting sends nothing. Repeats of one failure are held back per key
// (internal/sentrybound): a held event never reaches the seam or a client.

const sentryWarningDSNEnv = "SENTRY_DSN_PANEWIRE"

const sentryWarningFlush = 2 * time.Second

// sentryBoundInit guards the first allocation of App.sentryBound.
var sentryBoundInit sync.Mutex

// sentryLimiter returns the App's warning bound, allocating it on first use.
func (a *App) sentryLimiter() *sentrybound.Limiter {
	sentryBoundInit.Lock()
	defer sentryBoundInit.Unlock()
	if a.sentryBound == nil {
		a.sentryBound = new(sentrybound.Limiter)
	}
	return a.sentryBound
}

func (a *App) captureSentryWarning(fingerprint []string, message string, tags map[string]string) {
	key := sentrybound.Key(fingerprint, message)
	send, heldBack := a.sentryLimiter().Allow(key, a.Now())
	if !send {
		return
	}
	if heldBack > 0 {
		a.warn("sentry warning %q: %d events held back by the per-key bound", key, heldBack)
		tags = withHeldBackTag(tags, heldBack)
	}
	if a.SentryWarning != nil {
		a.SentryWarning(fingerprint, message, tags)
		return
	}
	dsn := strings.TrimSpace(os.Getenv(sentryWarningDSNEnv))
	if dsn == "" {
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

// withHeldBackTag returns a copy of tags that names how many events the bound
// held back before this one. The caller's map is left as it was.
func withHeldBackTag(tags map[string]string, heldBack int) map[string]string {
	out := make(map[string]string, len(tags)+1)
	for k, v := range tags {
		out[k] = v
	}
	out["held_back"] = strconv.Itoa(heldBack)
	return out
}

// scrubNodeSentryEvent drops the fields that can identify a user or request.
func scrubNodeSentryEvent(event *sentry.Event, _ *sentry.EventHint) *sentry.Event {
	event.User = sentry.User{}
	event.Request = nil
	event.Breadcrumbs = nil
	return event
}
