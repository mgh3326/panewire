package panewire

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/mgh3326/panewire/internal/fleet"
)

const laneReconcileInterval = 5 * time.Minute
const laneReconcileBackoff = 30 * time.Minute

// errLaneHeldByOtherPane is the cause of a pass that finds the job's lane name
// routed to another pane.
var errLaneHeldByOtherPane = errors.New("lane row targets another pane")

// laneNoticePasses is how many failed passes in a row a job's lane gets before
// the node sends its LANE_UNREGISTERED notice (one failed pass can be a hub blip).
const laneNoticePasses = 2

type laneRetry struct {
	failures int // failed registrations; three in a row start the back-off
	next     time.Time
	passes   int   // failed passes in a row, counted for the notice
	cause    error // the last failure of those passes
}

type laneReconciler struct {
	retries  map[string]laneRetry
	noticed  map[string]bool // jobs whose LANE_UNREGISTERED notice was delivered
	list     func(context.Context) (map[string]hubLaneProjection, error)
	register func(context.Context, HubActiveJob) error
	pending  func(HubActiveJob) bool
	notify   func(context.Context, HubActiveJob, int, error) error
}

// isPending reports whether the job's receipt still says its lane is unregistered.
func (r *laneReconciler) isPending(job HubActiveJob) bool {
	return r.pending != nil && r.pending(job)
}

// pass reconciles every job that has a pane. A pass is failed for a job when
// the lane list could not be read and no registration was made, or when the
// registration was refused or failed; a pass that finds the lane, or a
// registration that works, starts the count again. The notice goes out when a
// job's passes fail in a row and its receipt is still unregistered; a failed
// notice is tried again on the next failed pass.
func (r *laneReconciler) pass(ctx context.Context, jobs []HubActiveJob, now time.Time) {
	lanes, listErr := r.list(ctx)
	if listErr != nil {
		lanes = nil
	}
	if r.retries == nil {
		r.retries = make(map[string]laneRetry)
	}
	if r.noticed == nil {
		r.noticed = make(map[string]bool)
	}
	live := make(map[string]bool, len(jobs))
	for _, job := range jobs {
		live[job.JobID] = true
		if job.Pane == "" {
			continue
		}
		lane := job.AgentLabel
		if job.Role == "builder" {
			lane = job.OwnerLane
		}
		row, listed := lanes[lane]
		if listed && row.Pane == job.Pane {
			delete(r.retries, job.JobID)
			continue
		}
		retry := r.retries[job.JobID]
		failed := false
		switch {
		case listed:
			// The lane name is another pane's route. It is left as it is (a
			// registration never overwrites it), so this job's registration stays
			// unresolved and counts as a failed pass.
			failed, retry.cause = true, errLaneHeldByOtherPane
		case lanes == nil && !r.isPending(job):
			// Nothing in the job's ledger asks for a registration, and the list is
			// unreadable: no registration is made.
			failed, retry.cause = true, listErr
		case now.Before(retry.next):
			// Back-off after three failed registrations: no attempt this pass.
			if lanes == nil {
				failed, retry.cause = true, listErr
			}
		default:
			if err := r.register(ctx, job); err != nil {
				retry.failures++
				if retry.failures >= 3 {
					retry.next = now.Add(laneReconcileBackoff)
				}
				failed, retry.cause = true, err
			} else {
				delete(r.retries, job.JobID)
				continue
			}
		}
		if failed {
			retry.passes++
		}
		r.retries[job.JobID] = retry
		// Any pass that ends with the lane still missing and no registration
		// made retries a notice that has not gone out yet.
		if retry.passes >= laneNoticePasses && !r.noticed[job.JobID] && r.notify != nil && r.isPending(job) {
			if err := r.notify(ctx, job, retry.passes, retry.cause); err != nil {
				slog.Warn("lane notice not delivered; the next pass tries again", "job", job.JobID)
			} else {
				r.noticed[job.JobID] = true
			}
		}
	}
	for id := range r.retries {
		if !live[id] {
			delete(r.retries, id)
		}
	}
	for id := range r.noticed {
		if !live[id] {
			delete(r.noticed, id)
		}
	}
}

// countLaneListFailures wraps the pass's lane list read. The read's failure is
// swallowed by the pass (nil lanes still reconcile the pending jobs), so it
// counts as a silent error, once per streak per day. A failure counts only when
// the hub session was live both before and after the read: a read that starts
// live and dies with the session is a restart or reconnect, which the node
// already logs ("hub unavailable; retrying"). Such a failure is not silent, and
// it leaves an earlier streak standing (hk 8194, hk 8199).
func (client *HubClient) countLaneListFailures(list func(context.Context) (map[string]hubLaneProjection, error)) func(context.Context) (map[string]hubLaneProjection, error) {
	return func(ctx context.Context) (map[string]hubLaneProjection, error) {
		connected := client.hubSessionLive()
		lanes, err := list(ctx)
		switch {
		case err == nil:
			client.nodeLoopClearSilent("hub_lane_reconcile.go:list")
		case connected && client.hubSessionLive():
			client.nodeLoopNoteSilentError(nodeLaneReconcile, "hub_lane_reconcile.go:list", err)
		}
		return lanes, err
	}
}

// hubSessionLive reports whether the node's current hub session has not ended.
// serveConnection publishes its connection as signalsPeer and closes the
// connection's closed channel when it returns.
func (client *HubClient) hubSessionLive() bool {
	peer := client.signalsPeer.Load()
	if peer == nil {
		return false
	}
	select {
	case <-peer.closed:
		return false
	default:
		return true
	}
}

func (client *HubClient) runLaneReconcile(ctx context.Context) {
	if client.jobsInboxRoot == "" {
		return
	}
	list := client.nodeLanes
	if client.laneReconcileList != nil {
		list = client.laneReconcileList
	}
	list = client.countLaneListFailures(list)
	r := laneReconciler{list: list, pending: func(job HubActiveJob) bool {
		return pendingLaneRegistration(filepath.Join(client.jobsInboxRoot, "jobs", job.JobID, "events"))
	}, register: func(ctx context.Context, job HubActiveJob) error {
		if client.laneReconcileRegister != nil {
			return client.laneReconcileRegister(ctx, job)
		}
		config, _, err := client.resolveHubSpawnConfig()
		if err != nil {
			return err
		}
		err = fleet.ReconcileNodeLane(ctx, filepath.Join(client.jobsInboxRoot, "jobs"), config.HERDRSession, job.JobID, client.machineID)
		if err != nil {
			slog.Warn("job lane registration failed", "job", job.JobID)
		}
		return err
	}, notify: func(ctx context.Context, job HubActiveJob, passes int, cause error) error {
		config, _, err := client.resolveHubSpawnConfig()
		if err != nil {
			return err
		}
		return fleet.NoticeNodeLaneUnregistered(ctx, filepath.Join(client.jobsInboxRoot, "jobs"), config.HERDRSession, job.JobID, client.machineID, passes, cause)
	}}
	// A failed registration stays in the pass's retry set; it counts in the
	// day's errors so a stuck lane still shows.
	innerRegister := r.register
	r.register = func(ctx context.Context, job HubActiveJob) error {
		if err := innerRegister(ctx, job); err != nil {
			client.nodeLoopNoteError(nodeLaneReconcile)
			return err
		}
		return nil
	}
	ticks := client.laneReconcileTicks
	if ticks == nil {
		ticker := time.NewTicker(laneReconcileInterval)
		defer ticker.Stop()
		ticks = ticker.C
	}
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticks:
			client.nodeLoopTick(nodeLaneReconcile)
			jobs := scanHubActiveJobsForLimit(ctx, client.jobsInboxRoot, client.panesAliveHook(), 0)
			if client.laneReconcileJobs != nil {
				jobs = client.laneReconcileJobs(ctx)
			}
			r.pass(ctx, jobs, client.nowUTC())
		}
	}
}

// nodeLanes returns the hub's lane listing from the first endpoint that
// answers it. When every endpoint fails, the error names each endpoint's cause
// as a class (timeout, transport, status, decode, no lanes field, bad endpoint
// URL) in endpoint order. Causes never carry request headers, the token, the
// URL's query or userinfo, or response bytes.
func (client *HubClient) nodeLanes(ctx context.Context) (map[string]hubLaneProjection, error) {
	var causes []string
	for _, endpoint := range client.endpoints {
		u, err := url.Parse(endpoint)
		if err != nil {
			causes = append(causes, "bad endpoint URL")
			continue
		}
		if u.Scheme == "wss" {
			u.Scheme = "https"
		} else {
			u.Scheme = "http"
		}
		u.Path = "/v1/lanes"
		request, err := http.NewRequestWithContext(ctx, http.MethodGet, u.String(), nil)
		if err != nil {
			causes = append(causes, "bad endpoint URL")
			continue
		}
		request.Header = client.dialHeaders(endpoint)
		response, err := (&http.Client{Timeout: 15 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}).Do(request)
		if err != nil {
			causes = append(causes, hubLaneRequestCause(err))
			continue
		}
		var body struct {
			Lanes []hubLaneProjection `json:"lanes"`
		}
		err = json.NewDecoder(io.LimitReader(response.Body, 1<<20)).Decode(&body)
		response.Body.Close()
		switch {
		case response.StatusCode != http.StatusOK:
			causes = append(causes, "status "+strconv.Itoa(response.StatusCode))
			continue
		case err != nil && hubLaneTimedOut(err):
			causes = append(causes, "timeout")
			continue
		case err != nil:
			causes = append(causes, "decode")
			continue
		case body.Lanes == nil:
			causes = append(causes, "no lanes field")
			continue
		}
		lanes := make(map[string]hubLaneProjection, len(body.Lanes))
		for _, lane := range body.Lanes {
			lanes[lane.Lane] = lane
		}
		return lanes, nil
	}
	return nil, errHubLanesUnavailable(causes)
}

// hubLaneRequestCause classes a transport failure without its message: the
// net error's text can carry the request URL.
func hubLaneRequestCause(err error) string {
	if hubLaneTimedOut(err) {
		return "timeout"
	}
	var opErr *net.OpError
	if errors.As(err, &opErr) && opErr.Op != "" {
		return "transport " + opErr.Op
	}
	return "transport"
}

// hubLaneTimedOut reports a client or context deadline, the 15 s client
// timeout included.
func hubLaneTimedOut(err error) bool {
	var netErr net.Error
	return errors.Is(err, context.DeadlineExceeded) || (errors.As(err, &netErr) && netErr.Timeout())
}

// errHubLanesUnavailable joins the per-endpoint causes after the prefix that
// operators grep for, and bounds the whole message.
func errHubLanesUnavailable(causes []string) error {
	message := "hub lanes unavailable"
	if len(causes) > 0 {
		message += ": " + strings.Join(causes, "; ")
	}
	return errors.New(boundHubLanesUnavailableText(message))
}

// pendingLaneRegistration reports whether the job's lane is still unregistered
// by its ledger: job.spawned's flag, or a job.lane_registration_failed that a
// later job.lane_registered has not retired. A takeover registers after
// job.spawned, so its failure is recorded only by that event.
func pendingLaneRegistration(dir string) bool {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return false
	}
	sort.Slice(entries, func(i, j int) bool { return entries[i].Name() < entries[j].Name() })
	pending := false
	for _, entry := range entries {
		if entry.IsDir() || !strings.HasSuffix(entry.Name(), ".json") {
			continue
		}
		data, err := os.ReadFile(filepath.Join(dir, entry.Name()))
		if err != nil || len(data) > 16<<10 {
			continue
		}
		var event struct {
			Kind    string `json:"kind"`
			Payload struct {
				Unregistered bool `json:"lane_unregistered"`
			} `json:"payload"`
		}
		if json.Unmarshal(data, &event) != nil {
			continue
		}
		switch event.Kind {
		case "job.spawned":
			pending = event.Payload.Unregistered
		case "job.lane_registration_failed":
			pending = true
		case "job.lane_registered":
			pending = false
		}
	}
	return pending
}
