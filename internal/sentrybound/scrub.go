package sentrybound

import "github.com/getsentry/sentry-go"

// ScrubEvent drops the fields that can identify a user or a request. It is the
// BeforeSend hook of every Sentry client in this module.
func ScrubEvent(event *sentry.Event, _ *sentry.EventHint) *sentry.Event {
	event.User = sentry.User{}
	event.Request = nil
	event.Breadcrumbs = nil
	return event
}
