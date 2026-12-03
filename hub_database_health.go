package panewire

import (
	"context"
	"fmt"
	"net/http"
	"sync"
	"time"
)

// The hub's own database health (hk 8177; docs/hub-database-health.md). The
// hub's alerts and lane notices are rows in the same database, so a database
// failure cannot be reported through them while it lasts. The probe below
// watches the database from outside the request path, logs each transition
// once, and answers GET /v1/health/database for an out-of-band heartbeat.

const (
	// The probe pings every hubDatabaseProbeInterval. Two failed pings in a row
	// declare the database unavailable, so the declaration lands about 30 s
	// after the first failure, well inside the two minutes the contract allows.
	hubDatabaseProbeInterval = 30 * time.Second
	hubDatabaseProbeTimeout  = 10 * time.Second
	hubDatabaseProbeFailures = 2
	// hubDatabaseRepeatEvery bounds the repeat lines of one outage.
	hubDatabaseRepeatEvery = 15 * time.Minute

	hubDatabaseStateOK          = "ok"
	hubDatabaseStateUnavailable = "unavailable"
	hubDatabaseNoticeJob        = "hub-database"
)

// hubDatabaseHealth is the hub's view of its own database. The probe is the
// only writer; readers take mu.
type hubDatabaseHealth struct {
	mu       sync.Mutex
	state    string
	since    time.Time // the first failed probe of the current outage
	cause    string    // the reduced text of the latest failed probe
	failures int       // consecutive failed probes
	lastLine time.Time // when the latest unavailable line was logged
	// owed holds the recoveries whose lane notice has not persisted yet, in
	// order. A notice is retried on each probe while the database is ok.
	owed []hubDatabaseOutage

	ping  func(context.Context) error
	relay func(context.Context, hubJobEventPayload) relayLaneEventResult
}

// hubDatabaseOutage is one ended outage, for the recovery notice.
type hubDatabaseOutage struct {
	since, until time.Time
	cause        string
}

// hubDatabaseHealthBody is the body of GET /v1/health/database.
type hubDatabaseHealthBody struct {
	State string `json:"state"`
	Since string `json:"since,omitempty"`
	Cause string `json:"cause,omitempty"`
}

func newHubDatabaseHealth(h *HubServer) *hubDatabaseHealth {
	return &hubDatabaseHealth{
		state: hubDatabaseStateOK,
		ping:  h.inbox.store.db.PingContext,
		// A hub notice has no producer node, so it enters as ingress does.
		relay: func(ctx context.Context, event hubJobEventPayload) relayLaneEventResult {
			return h.relayLaneEventContext(ctx, event, nil)
		},
	}
}

// runDatabaseHealth probes until ctx ends. It runs only on a hub that has a
// database store.
func (h *HubServer) runDatabaseHealth(ctx context.Context) {
	ticker := time.NewTicker(hubDatabaseProbeInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			h.probeDatabase(ctx)
		}
	}
}

// probeDatabase pings the database once, records the result, and then sends
// any recovery notice that is owed. The timeout is wall-clock; the times the
// state records come from h.now.
func (h *HubServer) probeDatabase(ctx context.Context) {
	d := h.dbHealth
	if d == nil {
		return
	}
	pingCtx, cancel := context.WithTimeout(ctx, hubDatabaseProbeTimeout)
	err := d.ping(pingCtx)
	cancel()
	h.observeDatabase(h.now().UTC(), err)
	h.sendDatabaseNotices(ctx)
}

// observeDatabase records one probe result taken at at. It logs the
// ok-to-unavailable transition once, a repeat at most every
// hubDatabaseRepeatEvery while the outage lasts, and the unavailable-to-ok
// recovery once.
func (h *HubServer) observeDatabase(at time.Time, err error) {
	d := h.dbHealth
	d.mu.Lock()
	defer d.mu.Unlock()
	if err == nil {
		if d.state == hubDatabaseStateUnavailable {
			outage := hubDatabaseOutage{since: d.since, until: at, cause: d.cause}
			d.owed = append(d.owed, outage)
			h.logger.Info("hub database available again",
				"since", outage.since.UTC().Format(time.RFC3339), "duration", at.Sub(outage.since).Round(time.Second).String(), "cause", outage.cause)
		}
		d.state, d.cause, d.failures = hubDatabaseStateOK, "", 0
		return
	}
	d.failures++
	if d.failures == 1 {
		d.since = at
	}
	d.cause = hubDatabaseError("probe", err).Error()
	if d.state == hubDatabaseStateOK {
		if d.failures < hubDatabaseProbeFailures {
			return
		}
		d.state, d.lastLine = hubDatabaseStateUnavailable, at
		h.logger.Error("hub database unavailable", "since", d.since.UTC().Format(time.RFC3339), "cause", d.cause)
		return
	}
	if at.Sub(d.lastLine) >= hubDatabaseRepeatEvery {
		d.lastLine = at
		h.logger.Error("hub database still unavailable", "since", d.since.UTC().Format(time.RFC3339), "failures", d.failures, "cause", d.cause)
	}
}

// sendDatabaseNotices sends the owed recovery notices, oldest first, to the
// loops owner lane. A notice goes out only after a successful probe: nothing
// is sent while the database is unavailable or failing, since the lane event
// needs the database. A notice that does not persist stays owed and is retried
// on the next successful probe.
func (h *HubServer) sendDatabaseNotices(ctx context.Context) {
	d := h.dbHealth
	for {
		d.mu.Lock()
		if d.state != hubDatabaseStateOK || d.failures > 0 || len(d.owed) == 0 {
			d.mu.Unlock()
			return
		}
		outage := d.owed[0]
		d.mu.Unlock()

		text := fmt.Sprintf("hub database unavailable since %s, until %s (%s): %s",
			outage.since.UTC().Format(time.RFC3339), outage.until.UTC().Format(time.RFC3339),
			outage.until.Sub(outage.since).Round(time.Second), outage.cause)
		event := hubJobEventPayload{
			EventID: hubDatabaseNoticeJob + ":" + outage.since.UTC().Format(time.RFC3339Nano), JobID: hubDatabaseNoticeJob,
			OwnerLane: h.loopsNoticeLane(), NotifyType: "info",
			Text: utf8PrefixWithin(text, laneEventTextLimit), Host: "hub", Epoch: 1,
		}
		result := d.relay(ctx, event)
		if result.RejectedTooLong || result.PersistFailed {
			h.logger.Warn("hub database notice not persisted; retrying on the next probe", "since", outage.since.UTC().Format(time.RFC3339), "lane", h.loopsNoticeLane())
			return
		}
		d.mu.Lock()
		if len(d.owed) > 0 && d.owed[0].since.Equal(outage.since) {
			d.owed = d.owed[1:]
		}
		d.mu.Unlock()
	}
}

// databaseHealthSnapshot reads the state for the health endpoint.
func (h *HubServer) databaseHealthSnapshot() hubDatabaseHealthBody {
	if h.dbHealth == nil {
		return hubDatabaseHealthBody{State: hubDatabaseStateOK}
	}
	d := h.dbHealth
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.state == hubDatabaseStateOK {
		return hubDatabaseHealthBody{State: hubDatabaseStateOK}
	}
	return hubDatabaseHealthBody{State: hubDatabaseStateUnavailable, Since: d.since.UTC().Format(time.RFC3339), Cause: d.cause}
}

// handleDatabaseHealth answers 200 while the hub's database is usable and 503
// while it is not. It needs no more authority than /healthz.
func (h *HubServer) handleDatabaseHealth(writer http.ResponseWriter, _ *http.Request) {
	body := h.databaseHealthSnapshot()
	if body.State == hubDatabaseStateOK {
		writeJSON(writer, http.StatusOK, body)
		return
	}
	writeJSON(writer, http.StatusServiceUnavailable, body)
}
