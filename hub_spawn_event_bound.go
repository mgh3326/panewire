package panewire

import (
	"strconv"

	"github.com/getsentry/sentry-go"
	"github.com/mgh3326/panewire/internal/sentrybound"
)

// newSpawnSentryClient builds a spawn client from spawnSentryOptions with the
// per-key event bound applied after sentrybound.ScrubEvent: a held event is dropped
// before it reaches the transport. The production client and the test seam both
// build through here, so tests bound events the way the hub does. A nil
// transport uses Sentry's default. Transactions never reach BeforeSend (sentry-go
// sends them through BeforeSendTransaction), so they are not held.
func (h *HubServer) newSpawnSentryClient(dsn string, transport sentry.Transport) (*sentry.Client, error) {
	options := spawnSentryOptions(dsn)
	options.Transport = transport
	scrub := options.BeforeSend
	options.BeforeSend = func(event *sentry.Event, hint *sentry.EventHint) *sentry.Event {
		event = scrub(event, hint)
		if event == nil {
			return nil
		}
		key := sentrybound.Key(event.Fingerprint, event.Message)
		send, heldBack := h.spawnEventBound.Allow(key, h.now)
		if !send {
			return nil
		}
		if heldBack > 0 {
			h.logger.Warn("sentry events held back", "key", key, "held_back", heldBack)
			if event.Tags == nil {
				event.Tags = make(map[string]string, 1)
			}
			event.Tags["held_back"] = strconv.Itoa(heldBack)
		}
		return event
	}
	return sentry.NewClient(options)
}
