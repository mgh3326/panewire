package panewire

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
	"time"

	"golang.org/x/sys/unix"
)

const (
	lanesFileMaxBytes         = 64 << 10
	lanesWriteRequestMaxBytes = 8 << 10
	lanesBackupsKept          = 10
	// lanesNodeFileReserveBytes is the tail of the lanes file that only
	// operator writes may grow into: a node write never leaves the file
	// larger than lanesNodeFileMaxBytes, so one node token can never consume
	// the space operator administration needs.
	lanesNodeFileReserveBytes = 8 << 10
	lanesNodeFileMaxBytes     = lanesFileMaxBytes - lanesNodeFileReserveBytes
	// defaultLanesNodeRowCap bounds the lane rows one node credential may
	// own. Sixty-four rows is far above the pane count one machine hosts,
	// yet even all-maximum-length fields keep a node's footprint under half
	// the node byte budget.
	defaultLanesNodeRowCap = 64
)

var (
	// LaneNamePattern is the shared contract for a configured panewire lane.
	LaneNamePattern = regexp.MustCompile(`^[a-z0-9_-]{1,32}$`)
	lanePanePattern = regexp.MustCompile(`^w[A-Za-z0-9]+:p[A-Za-z0-9]+$`)

	errLanesWriteUnconfigured = errors.New("lanes path is not configured")
	errLanesWriteInvalid      = errors.New("lanes file is invalid")
	errLanesWriteFailed       = errors.New("lanes file write failed")
	errLanesFileFull          = errors.New("lanes file is full")
	errLaneQuotaExceeded      = errors.New("node lane quota is exhausted")
	errLaneNotFound           = errors.New("lane was not found")
	errLaneProtected          = errors.New("lane is protected")
	errLaneMachineMismatch    = errors.New("lane machine does not match the authenticated node")
	// errLaneTakeoverUnconfirmed refuses a takeover unless the accepted spawn
	// names the predecessor and a lane row is explicitly bound to that job.
	errLaneTakeoverUnconfirmed = errors.New("lane takeover is not confirmed by the predecessor job")
	// errLaneTakeoverAmbiguous refuses a takeover when several rows are bound
	// to the predecessor job: moving one would strand the others' reports.
	errLaneTakeoverAmbiguous = errors.New("lane takeover is ambiguous: several rows are bound to the predecessor job")
)

// validLaneReference accepts current lane names and labels used by older
// versions for existing lanes. Apply LaneNamePattern when creating names;
// references to persisted lanes must stay readable during upgrades.
func validLaneReference(lane string) bool {
	return LaneNamePattern.MatchString(lane) || hubAgentLabelPattern.MatchString(lane)
}

type hubLaneWriteRequest struct {
	Machine  string              `json:"machine"`
	Pane     string              `json:"pane"`
	Job      string              `json:"job,omitempty"`
	Parent   string              `json:"parent"`
	Sink     bool                `json:"sink"`
	Standby  *reportRelayStandby `json:"standby"`
	Takeover string              `json:"takeover,omitempty"`
	// standbyPresent records an explicit standby (even null) so an omitted
	// one preserves the row's existing alternate destination.
	standbyPresent bool
}

func (body *hubLaneWriteRequest) UnmarshalJSON(data []byte) error {
	if bytes.Equal(bytes.TrimSpace(data), []byte("null")) {
		return errors.New("lane request must be an object")
	}
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(data, &fields); err != nil || fields == nil {
		return errors.New("lane request must be an object")
	}
	for field := range fields {
		switch field {
		case "machine", "pane", "job", "parent", "sink", "standby", "takeover":
		default:
			return fmt.Errorf("unknown lane request field %q", field)
		}
	}
	decodeString := func(name string, destination *string) error {
		value, present := fields[name]
		if !present || bytes.Equal(bytes.TrimSpace(value), []byte("null")) {
			if present {
				return fmt.Errorf("lane request field %q must be a string", name)
			}
			return nil
		}
		if err := json.Unmarshal(value, destination); err != nil {
			return fmt.Errorf("lane request field %q must be a string", name)
		}
		return nil
	}
	if err := decodeString("machine", &body.Machine); err != nil {
		return err
	}
	if err := decodeString("pane", &body.Pane); err != nil {
		return err
	}
	if err := decodeString("job", &body.Job); err != nil {
		return err
	}
	if err := decodeString("parent", &body.Parent); err != nil {
		return err
	}
	if err := decodeString("takeover", &body.Takeover); err != nil {
		return err
	}
	if value, present := fields["sink"]; present {
		if bytes.Equal(bytes.TrimSpace(value), []byte("null")) || json.Unmarshal(value, &body.Sink) != nil {
			return errors.New("lane request field sink must be a boolean")
		}
	}
	if value, present := fields["standby"]; present {
		body.standbyPresent = true
		if !bytes.Equal(bytes.TrimSpace(value), []byte("null")) {
			var standby reportRelayStandby
			if err := json.Unmarshal(value, &standby); err != nil {
				return errors.New("lane request field standby must be an object")
			}
			body.Standby = &standby
		}
	}
	return nil
}

type hubLaneDeleteResponse struct {
	Lane    string `json:"lane"`
	Removed bool   `json:"removed"`
}

type lanesFileSnapshot struct {
	Bytes   []byte
	Routes  map[string]reportRelayRoute
	Control lanesFileControl
	Exists  bool
}

// lanesWriteOps keeps filesystem failure injection local to package tests
// without weakening the production path or replacing its OS file lock.
type lanesWriteOps struct {
	createBackup func(path string, contents []byte, now time.Time) error
	createTemp   func(directory, pattern string) (*os.File, error)
	rename       func(oldPath, newPath string) error
	remove       func(path string) error
}

// authorizeLanesCaller authenticates a /v1/lanes request. The operator
// bearer keeps the whole surface and reports an empty machine id. Otherwise
// the request must satisfy authorizeAgent — the node bearer plus the matching
// X-Panewire-Machine-ID header — and the returned machine id scopes every
// route lookup to lanes that machine owns.
func (h *HubServer) authorizeLanesCaller(request *http.Request) (nodeMachine string, ok bool) {
	if h.authorizeOperator(request) {
		return "", true
	}
	return h.authorizeAgent(request)
}

func (h *HubServer) handlePutLane(writer http.ResponseWriter, request *http.Request) {
	nodeMachine, ok := h.authorizeLanesCaller(request)
	if !ok {
		hubUnauthorized(writer)
		return
	}
	lane := request.PathValue("lane")
	if !LaneNamePattern.MatchString(lane) {
		writeLaneJSONError(writer, http.StatusBadRequest, "invalid_lane")
		return
	}
	var body hubLaneWriteRequest
	decoder := json.NewDecoder(http.MaxBytesReader(writer, request.Body, lanesWriteRequestMaxBytes))
	decoder.DisallowUnknownFields()
	if decoder.Decode(&body) != nil {
		writeLaneJSONError(writer, http.StatusBadRequest, "invalid_lane_request")
		return
	}
	var trailing any
	if decoder.Decode(&trailing) != io.EOF {
		writeLaneJSONError(writer, http.StatusBadRequest, "invalid_lane_request")
		return
	}

	projection, created, err := h.putLane(lane, body, nodeMachine)
	if err != nil {
		if errors.Is(err, errLaneMachineMismatch) {
			writeLaneJSONError(writer, http.StatusForbidden, "lane_machine_mismatch")
			return
		}
		if errors.Is(err, errLaneTakeoverAmbiguous) {
			writeLaneJSONError(writer, http.StatusConflict, "lane_takeover_ambiguous")
			return
		}
		if errors.Is(err, errLaneTakeoverUnconfirmed) {
			writeLaneJSONError(writer, http.StatusConflict, "lane_takeover_unconfirmed")
			return
		}
		if errors.Is(err, errLaneRequestInvalid) {
			writeLaneJSONError(writer, http.StatusBadRequest, "invalid_lane_request")
			return
		}
		if errors.Is(err, errLaneProtected) {
			writeLaneJSONError(writer, http.StatusConflict, "lane_protected")
			return
		}
		if errors.Is(err, errAuthorityLaneDirectWrite) {
			writeAuthorityLaneError(writer, "authority_lane_direct_write")
			return
		}
		if errors.Is(err, errAuthorityLanePolicyUnavailable) {
			writeAuthorityLaneError(writer, "authority_lane_policy_unavailable")
			return
		}
		if errors.Is(err, errLaneQuotaExceeded) {
			writeLaneJSONError(writer, http.StatusTooManyRequests, "lane_quota_exceeded")
			return
		}
		if errors.Is(err, errLanesFileFull) {
			writeLaneJSONError(writer, http.StatusRequestEntityTooLarge, "lanes_file_full")
			return
		}
		writeLanesWriteError(writer, err)
		return
	}
	status := http.StatusOK
	if created {
		status = http.StatusCreated
	}
	h.startArtifactPass(false)
	writeJSON(writer, status, projection)
}

func (h *HubServer) handleDeleteLane(writer http.ResponseWriter, request *http.Request) {
	nodeMachine, ok := h.authorizeLanesCaller(request)
	if !ok {
		hubUnauthorized(writer)
		return
	}
	lane := request.PathValue("lane")
	if !validLaneReference(lane) {
		writeLaneJSONError(writer, http.StatusBadRequest, "invalid_lane")
		return
	}
	expect := laneRouteExpectation{Machine: request.URL.Query().Get("expect_machine"), Pane: request.URL.Query().Get("expect_pane")}
	if (expect.Machine != "" && !machineIDPattern.MatchString(expect.Machine)) || len(expect.Pane) > 128 {
		writeLaneJSONError(writer, http.StatusBadRequest, "invalid_expected_route")
		return
	}
	if err := h.deleteLane(lane, nodeMachine, expect); err != nil {
		switch {
		case errors.Is(err, errLaneRouteChanged):
			writeLaneJSONError(writer, http.StatusConflict, "lane_route_changed")
		case errors.Is(err, errLaneMachineMismatch):
			writeLaneJSONError(writer, http.StatusForbidden, "lane_machine_mismatch")
		case errors.Is(err, errAuthorityLaneDirectWrite):
			writeAuthorityLaneError(writer, "authority_lane_direct_write")
		case errors.Is(err, errAuthorityLanePolicyUnavailable):
			writeAuthorityLaneError(writer, "authority_lane_policy_unavailable")
		case errors.Is(err, errLaneNotFound):
			writeLaneJSONError(writer, http.StatusNotFound, "lane_not_found")
		case errors.Is(err, errLaneProtected):
			writeLaneJSONError(writer, http.StatusConflict, "lane_protected")
		case errors.Is(err, errLanesFileFull):
			writeLaneJSONError(writer, http.StatusRequestEntityTooLarge, "lanes_file_full")
		default:
			writeLanesWriteError(writer, err)
		}
		return
	}
	writeJSON(writer, http.StatusOK, hubLaneDeleteResponse{Lane: lane, Removed: true})
}

var errLaneRequestInvalid = errors.New("lane request is invalid")
var errAuthorityLaneDirectWrite = errors.New("authority lane direct write is disabled")

// nodeLaneFieldScope decides field-level scope for a node-authenticated write
// before request validation. The body machine and the standby machine may
// only be the node's own, so every other value — a foreign machine, a machine
// that exists only in some route, or an unknown one — answers the same
// refusal. A sink route has no machine and can never belong to a node. The
// parent is only a routing pointer: it may name an existing lane on any
// machine, but a missing parent and a sink parent (a terminal row with no
// machine to route through) keep the shared 403, while the parent's shape
// errors keep the shared 400.
func nodeLaneFieldScope(nodeMachine, lane string, body hubLaneWriteRequest, routes map[string]reportRelayRoute) error {
	if body.Sink || body.Machine != nodeMachine {
		return errLaneMachineMismatch
	}
	if body.standbyPresent && body.Standby != nil && body.Standby.Machine != nodeMachine {
		return errLaneMachineMismatch
	}
	if body.Parent != "" {
		if !validLaneReference(body.Parent) || body.Parent == lane {
			return errLaneRequestInvalid
		}
		if parent, found := routes[body.Parent]; !found || parent.Sink {
			return errLaneMachineMismatch
		}
	}
	return nil
}

// laneHasForeignChild reports whether any route owned by a machine other than
// the node's — including a sink, which belongs to no machine — names lane as
// its parent. Deleting or re-creating that name would orphan or redirect the
// foreign lane's upward reports.
func laneHasForeignChild(routes map[string]reportRelayRoute, lane, nodeMachine string) bool {
	for _, route := range routes {
		if route.Parent == lane && route.Machine != nodeMachine {
			return true
		}
	}
	return false
}

// laneHasForeignJob reports whether any machine other than the caller's has
// a live job whose owner lane is the lane. Job reports resolve their route
// by owner lane name (resolveRelayRoute), so taking or dropping the name
// redirects reports that belong to another machine. The h.jobs scan covers
// the reconnect window: connect() empties a node's activeJobs until its
// first heartbeat while its still-running jobs stay registered in h.jobs.
// Callers run inside the lanes file lock; this takes h.mu the way
// controlPlaneAuthorityDecision does.
func (h *HubServer) laneHasForeignJob(lane, nodeMachine string) bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	for machine, record := range h.nodes {
		if machine == nodeMachine || record == nil {
			continue
		}
		for _, job := range record.activeJobs {
			if job.OwnerLane == lane {
				return true
			}
		}
	}
	for _, job := range h.jobs {
		if job == nil || job.Completed || job.Node == nodeMachine {
			continue
		}
		if job.OwnerLane == lane {
			return true
		}
	}
	return false
}

// laneHasForeignReference joins the two ways a lane name already carries a
// foreign machine's reports: a route that parents to it and a live job that
// reports to it.
func (h *HubServer) laneHasForeignReference(routes map[string]reportRelayRoute, lane, nodeMachine string) bool {
	return laneHasForeignChild(routes, lane, nodeMachine) || h.laneHasForeignJob(lane, nodeMachine)
}

// laneTakeoverChainBound caps how far above the successor's --parent-job the
// hub walks for an ancestor takeover. The predecessor's client authorizes the
// takeover with the job the task was bound to (an ancestor of --parent-job
// after rebindInherited), while the hub trusts only its own durable spawn
// records.
const laneTakeoverChainBound = 8

type laneSpawnProof struct {
	task hubSpawnTask
	// takeover is the accepted spawn record of body.Takeover: the placement
	// a takeover move must match before it redirects the row.
	takeover hubSpawnTask
	valid    bool
}

// laneSpawnProof reads the accepted spawn before the lanes file lock. The
// authenticated node is bound to the durable node placement; the parent chain
// is trusted only from the saved spawn arguments.
//
// acceptedSpawnRecord reports whether the hub's durable store holds an
// accepted spawn for job: the saved request names the job and a successful
// outcome pins the host and pane. Every hop of a takeover chain must meet
// this bar.
func (h *HubServer) acceptedSpawnRecord(ctx context.Context, job string) (hubSpawnTask, bool) {
	if h.inbox == nil || h.inbox.store == nil || job == "" {
		return hubSpawnTask{}, false
	}
	task, err := h.inbox.store.latestSpawnForJob(ctx, job)
	if err != nil || task.Job != job || hubStoredSpawnIdentity(task.Request.Args).Job != job || task.Outcome.RC != 0 || task.Outcome.Host == "" || task.Outcome.Pane == "" {
		return hubSpawnTask{}, false
	}
	return task, true
}

// takeoverChainRecord proves takeover against the successor's --parent-job
// chain from the hub's own durable spawn records, bounded by
// laneTakeoverChainBound with every hop accepted, and returns the accepted
// record of the takeover job its placement is checked against.
func (h *HubServer) takeoverChainRecord(ctx context.Context, successorParent, takeover string) (hubSpawnTask, bool) {
	if successorParent == "" || takeover == "" {
		return hubSpawnTask{}, false
	}
	if successorParent == takeover {
		return h.acceptedSpawnRecord(ctx, takeover)
	}
	current := successorParent
	for range laneTakeoverChainBound {
		task, ok := h.acceptedSpawnRecord(ctx, current)
		if !ok {
			return hubSpawnTask{}, false
		}
		parent := hubSpawnFlagArg(task.Request.Args, "--parent-job")
		if parent == "" {
			return hubSpawnTask{}, false
		}
		if parent == takeover {
			return h.acceptedSpawnRecord(ctx, takeover)
		}
		current = parent
	}
	return hubSpawnTask{}, false
}

// laneSpawnProof reads the accepted successor spawn before the lanes file
// lock. The authenticated node is bound to the durable node placement; the
// takeover must equal the successor's --parent-job or an ancestor of it on
// the --parent-job chain proven from the hub's own durable spawn records.
func (h *HubServer) laneSpawnProof(nodeMachine string, body hubLaneWriteRequest) laneSpawnProof {
	if h.inbox == nil || h.inbox.store == nil || nodeMachine == "" || body.Job == "" {
		return laneSpawnProof{}
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	task, err := h.inbox.store.latestSpawnForJob(ctx, body.Job)
	if err != nil || task.Job != body.Job || task.Node == nil || task.Node.Machine != nodeMachine || hubStoredSpawnIdentity(task.Request.Args).Job != body.Job {
		return laneSpawnProof{}
	}
	if task.Outcome.RC == 0 && task.Outcome.Pane != "" && (task.Outcome.Host != nodeMachine || task.Outcome.Pane != body.Pane) {
		return laneSpawnProof{}
	}
	if body.Takeover == "" {
		return laneSpawnProof{task: task, valid: true}
	}
	successorParent := hubSpawnFlagArg(task.Request.Args, "--parent-job")
	record, ok := h.takeoverChainRecord(ctx, successorParent, body.Takeover)
	if !ok {
		return laneSpawnProof{}
	}
	return laneSpawnProof{task: task, takeover: record, valid: true}
}

// laneTakeoverRow moves only the row sitting at the takeover job's accepted
// placement. Pane ids are host-local and reusable, so a row bound to the job
// at any other pane — including one bound while the job's spawn was still
// pending — refuses the move; neither is a historical spawn pane alone ever
// enough to identify the row. The takeover row is checked first: the
// same-pane convergence below is only a retry fallback for a move that
// already happened, and must never pre-empt a predecessor row that still
// needs moving.
func laneTakeoverRow(body hubLaneWriteRequest, proof laneSpawnProof, routes map[string]reportRelayRoute) (string, reportRelayRoute, bool, *hubLaneProjection, error) {
	if !proof.valid || body.Job != proof.task.Job {
		return "", reportRelayRoute{}, false, nil, errLaneTakeoverUnconfirmed
	}
	name, row, count := laneRowForJob(routes, body.Takeover)
	if count > 1 {
		// Several rows claim the predecessor job: moving one would strand the
		// others' reports, so the takeover is refused outright.
		return "", reportRelayRoute{}, false, nil, errLaneTakeoverAmbiguous
	}
	if count == 1 {
		if row.Machine != proof.takeover.Outcome.Host || row.Pane != proof.takeover.Outcome.Pane {
			return "", reportRelayRoute{}, false, nil, errLaneTakeoverUnconfirmed
		}
		return name, row, true, nil, nil
	}
	// No row is still bound to the takeover job, so a retry converges only
	// on a row stamped by this takeover: taken_over_from names the
	// predecessor and the row is bound to the successor, under any lane
	// name. A successor-held row without that stamp proves nothing about
	// this takeover, so the retry refuses instead of reporting success.
	for candidate, route := range routes {
		if route.Sink || route.Machine != body.Machine || route.Pane != body.Pane || route.Job != body.Job || route.TakenOverFrom != body.Takeover {
			continue
		}
		projection := hubLaneProjection{Lane: candidate, Machine: route.Machine, Pane: route.Pane, Parent: route.Parent, Sink: route.Sink, Standby: route.Standby}
		return "", reportRelayRoute{}, false, &projection, nil
	}
	return "", reportRelayRoute{}, false, nil, errLaneTakeoverUnconfirmed
}

// laneRowForJob resolves the rows bound to a job. The count tells zero rows
// from one from several: only one row may move.
func laneRowForJob(routes map[string]reportRelayRoute, job string) (string, reportRelayRoute, int) {
	name, row, count := "", reportRelayRoute{}, 0
	for lane, route := range routes {
		if route.Sink || route.Job != job {
			continue
		}
		if count == 0 {
			name, row = lane, route
		}
		count++
	}
	return name, row, count
}

// recordedJob copies the hub's record of a job, or nil when the hub has never
// seen it. The copy keeps the caller outside h.mu.
func (h *HubServer) recordedJob(id string) *hubJobRecord {
	h.mu.Lock()
	defer h.mu.Unlock()
	record := h.jobs[id]
	if record == nil {
		return nil
	}
	copied := *record
	return &copied
}

// laneRowAt finds the one non-sink row routed to a machine's pane and returns
// its name. Two rows on one pane are ambiguous and read as not found, so a
// takeover never picks between them.
func laneRowAt(routes map[string]reportRelayRoute, machine, pane string) (string, reportRelayRoute, bool) {
	name, row, count := "", reportRelayRoute{}, 0
	for lane, route := range routes {
		if route.Sink || route.Machine != machine || route.Pane != pane {
			continue
		}
		if count == 0 {
			name, row = lane, route
		}
		count++
	}
	return name, row, count == 1
}

// reserveNodeRow makes room for one more row the node will own. It reuses the
// node's own rows whose panes its fresh snapshot no longer lists, and refuses
// only when too few qualify to bring it back under the cap; the route set is
// left untouched in that case.
func (h *HubServer) reserveNodeRow(routes map[string]reportRelayRoute, nodeMachine string) ([]string, error) {
	over := countMachineLanes(routes, nodeMachine) - h.lanesNodeRowCap + 1
	if over <= 0 {
		return nil, nil
	}
	dead := h.evictableLanes(routes, nodeMachine)
	if len(dead) < over {
		return nil, errLaneQuotaExceeded
	}
	evicted := dead[:over]
	for _, victim := range evicted {
		delete(routes, victim)
	}
	return evicted, nil
}

func (h *HubServer) putLane(lane string, body hubLaneWriteRequest, nodeMachine string) (hubLaneProjection, bool, error) {
	if h.reportRelayPath == "" {
		return hubLaneProjection{}, false, errLanesWriteUnconfigured
	}
	var projection hubLaneProjection
	var created bool
	var evicted []string
	routeJob := ""
	// Database reads stay outside the shared lanes file lock. The decision is
	// applied only after the locked file has passed its existing scope and
	// validation checks.
	var spawnProof laneSpawnProof
	if nodeMachine != "" && body.Job != "" {
		spawnProof = h.laneSpawnProof(nodeMachine, body)
	}
	// written is the lane name the write actually publishes: a takeover may
	// move a row named differently from the requested name. takeoverMoved
	// records that move for the taken_over_from stamp below.
	written := lane
	takeoverMoved := false
	unchanged := false
	err := withLanesFileLock(h.reportRelayPath, func() error {
		evicted = nil
		if nodeMachine == "" {
			// The authority decision comes from hub configuration, never from
			// the lanes file, so it is answered before the source is read.
			// Deciding after the read would let a malformed lanes file report
			// lanes_invalid for a write this hub refuses outright.
			if err := h.controlPlaneAuthorityDecision(lane); err != nil {
				return err
			}
		}
		snapshot, err := readLanesFileForWrite(h.reportRelayPath)
		if err != nil {
			return err
		}
		existing, exists := snapshot.Routes[lane]
		if nodeMachine != "" {
			// Field scope runs before validation so the machine, standby and
			// parent fields answer identically for a foreign, a missing and
			// an owned lane.
			if err := nodeLaneFieldScope(nodeMachine, lane, body, snapshot.Routes); err != nil {
				return err
			}
			// Every remaining field validates before the row-scope checks
			// below: the same 400 answers a malformed body whatever the lane,
			// so a PUT is not an existence oracle. The node parent check
			// already ran as scope, so validation sees the parent cleared.
			remaining := body
			remaining.Parent = ""
			if err := validateLaneWriteRequest(h, lane, remaining, snapshot.Routes); err != nil {
				return err
			}
			moved := false
			if body.Takeover != "" {
				// A --parent-job successor takes over the row its predecessor's
				// pane holds, whatever that row is named: the lane the task's
				// findings already use follows the work onto the successor's
				// machine. The durable accepted spawn proves the parent; without
				// it, no other machine's lane may be moved.
				name, row, found, held, err := laneTakeoverRow(body, spawnProof, snapshot.Routes)
				if err != nil {
					return err
				}
				if held != nil {
					// A retried takeover converges on the row this pane
					// already holds; writing again would add a second row.
					projection, unchanged = *held, true
					return nil
				}
				if found {
					moved = true
					takeoverMoved = true
					written, existing, exists = name, row, true
					if existing.Machine != nodeMachine {
						if evicted, err = h.reserveNodeRow(snapshot.Routes, nodeMachine); err != nil {
							return err
						}
					}
					if err := h.controlPlaneAuthorityDecision(written); err != nil {
						return err
					}
					if existing.Protected {
						return errLaneProtected
					}
				}
			}
			if !moved {
				// Row scope: an existing row must already belong to the node,
				// and a new row may take no name another machine's reports
				// already route through — neither a lane that names it parent
				// nor a live job that reports to it.
				if exists && existing.Machine != nodeMachine {
					return errLaneMachineMismatch
				}
				if !exists && h.laneHasForeignReference(snapshot.Routes, lane, nodeMachine) {
					return errLaneMachineMismatch
				}
				// Only a lane the node already owns may reveal that it is
				// protected. A foreign or missing authority name returns the
				// same refusal as any other write the node may not make.
				if err := h.controlPlaneAuthorityDecision(lane); err != nil {
					if errors.Is(err, errAuthorityLaneDirectWrite) && !(exists && existing.Machine == nodeMachine) {
						return errLaneMachineMismatch
					}
					return err
				}
			}
		} else {
			if err := validateLaneWriteRequest(h, lane, body, snapshot.Routes); err != nil {
				return err
			}
		}
		// The lane row's job binding survives unrelated writes: a write that
		// leaves machine and pane unchanged and carries no valid proof of its
		// own keeps the existing binding, stamp included. Only a route change
		// or a proven write clears or replaces them, so an operator
		// 'lanes add' without --job and an old daemon's re-register keep the
		// binding a later --parent-job takeover moves. A takeover move stamps
		// the row with the predecessor job as its retry evidence.
		routeTakenOverFrom := ""
		if spawnProof.valid {
			routeJob = body.Job
			if takeoverMoved {
				routeTakenOverFrom = body.Takeover
			} else if exists && !body.Sink && body.Machine == existing.Machine && body.Pane == existing.Pane {
				routeTakenOverFrom = existing.TakenOverFrom
			}
		} else if exists && !body.Sink && body.Machine == existing.Machine && body.Pane == existing.Pane {
			routeJob = existing.Job
			routeTakenOverFrom = existing.TakenOverFrom
		} else {
			routeJob = ""
		}

		route := reportRelayRoute{Machine: body.Machine, Pane: body.Pane, Job: routeJob, TakenOverFrom: routeTakenOverFrom, Parent: body.Parent, Deliver: existing.Deliver, Protected: existing.Protected, Standby: existing.Standby}
		// Failover swaps only machine/pane; preserve an omitted standby so a later
		// reverse swap still has its alternate destination.
		if body.standbyPresent {
			route.Standby = body.Standby
		}
		if body.Sink {
			route.Sink = true
			route.Machine = ""
			route.Pane = ""
			route.Standby = nil
		}
		// The quota checks run only after every scope, validation and
		// authority decision above: a write that reaches this line was
		// otherwise valid, so the refusal reveals nothing about foreign or
		// authority names. Updating a row the node already owns is allowed at
		// the cap — the cap bounds creates, not maintenance of existing rows.
		// At the cap the node's own rows whose panes its fresh snapshot no
		// longer lists are reused first; it is refused only when too few
		// qualify to bring it back under the cap, and then nothing changes.
		if nodeMachine != "" && !exists {
			if evicted, err = h.reserveNodeRow(snapshot.Routes, nodeMachine); err != nil {
				return err
			}
		}
		if snapshot.Routes == nil {
			snapshot.Routes = make(map[string]reportRelayRoute)
		}
		snapshot.Routes[written] = route
		contents, err := encodeLanesFile(snapshot)
		if err != nil {
			return err
		}
		// A node write may never grow the shared file into the operator
		// reserve. One that does not enlarge the file is unaffected, so a
		// node already past the line can still shrink its rows back under it.
		if nodeMachine != "" && len(contents) > lanesNodeFileMaxBytes && len(contents) > len(snapshot.Bytes) {
			return errLanesFileFull
		}
		if err := h.replaceLanesFile(h.reportRelayPath, snapshot, contents, lanesBackupNow(h)); err != nil {
			return err
		}
		created = !exists
		h.enrollArtifactLane(written, h.now().UTC())
		h.laneLife.noteWrite(written, lanesBackupNow(h))
		for _, victim := range evicted {
			h.laneLife.forget(victim)
		}
		projection = hubLaneProjection{Lane: written, Machine: route.Machine, Pane: route.Pane, Parent: route.Parent, Sink: route.Sink, Standby: route.Standby}
		return nil
	})
	if err != nil {
		return hubLaneProjection{}, false, err
	}
	if unchanged {
		return projection, false, nil
	}
	for _, victim := range evicted {
		h.logger.Info("lane released", "lane", victim, "reason", "cap-eviction")
		h.broadcastLanesChanged(victim, "remove")
	}
	if moved := written != lane; moved {
		h.logger.Info("lane taken over", "lane", written, "requested", lane, "job", body.Takeover, "machine", body.Machine, "pane", body.Pane)
	}
	h.broadcastLanesChanged(written, map[bool]string{true: "add", false: "update"}[created])
	return projection, created, nil
}

// laneRouteExpectation guards a delete: a non-empty field must equal the
// lane's current route, so reaping a finished pane never removes a lane that
// a newer attempt has since re-registered.
type laneRouteExpectation struct{ Machine, Pane string }

var errLaneRouteChanged = errors.New("lane route changed")

func (h *HubServer) deleteLane(lane, nodeMachine string, expect laneRouteExpectation) error {
	if h.reportRelayPath == "" {
		return errLanesWriteUnconfigured
	}
	err := withLanesFileLock(h.reportRelayPath, func() error {
		if nodeMachine == "" {
			if err := h.controlPlaneAuthorityDecision(lane); err != nil {
				return err
			}
		}
		snapshot, err := readLanesFileForWrite(h.reportRelayPath)
		if err != nil {
			return err
		}
		route, exists := snapshot.Routes[lane]
		if nodeMachine != "" {
			// One refusal for missing and foreign lanes alike: a node cannot
			// probe which it was. The authority guard still applies to a lane
			// the node owns. A lane a foreign machine still routes through —
			// a route that names it parent or a live job that reports to it —
			// is refused the same way: removing it strands those reports and
			// frees the name for another node to claim.
			if !exists || route.Machine != nodeMachine || h.laneHasForeignReference(snapshot.Routes, lane, nodeMachine) {
				return errLaneMachineMismatch
			}
			if err := h.controlPlaneAuthorityDecision(lane); err != nil {
				return err
			}
		}
		if !exists {
			return errLaneNotFound
		}
		if route.Protected {
			return errLaneProtected
		}
		if (expect.Machine != "" && route.Machine != expect.Machine) || (expect.Pane != "" && route.Pane != expect.Pane) {
			return errLaneRouteChanged
		}
		delete(snapshot.Routes, lane)
		contents, err := encodeLanesFile(snapshot)
		if err != nil {
			return err
		}
		// Same reserve rule as PUT: a delete can only grow the file when the
		// bytes on disk were not written by encodeLanesFile (a compact
		// hand-edited file re-encodes larger), and even that edge must not
		// spend the operator headroom.
		if nodeMachine != "" && len(contents) > lanesNodeFileMaxBytes && len(contents) > len(snapshot.Bytes) {
			return errLanesFileFull
		}
		return h.replaceLanesFile(h.reportRelayPath, snapshot, contents, lanesBackupNow(h))
	})
	if err != nil {
		return err
	}
	h.laneLife.forget(lane)
	h.broadcastLanesChanged(lane, "remove")
	return nil
}

func validateLaneWriteRequest(h *HubServer, lane string, body hubLaneWriteRequest, routes map[string]reportRelayRoute) error {
	if !LaneNamePattern.MatchString(lane) {
		return errLaneRequestInvalid
	}
	if body.Takeover != "" && (!hubJobIDPattern.MatchString(body.Takeover) || body.Sink) {
		return errLaneRequestInvalid
	}
	if body.Parent != "" {
		if !validLaneReference(body.Parent) || body.Parent == lane {
			return errLaneRequestInvalid
		}
		if _, exists := routes[body.Parent]; !exists {
			return errLaneRequestInvalid
		}
	}
	if body.Sink {
		// The loader gives an explicit sink precedence over transport fields.
		// Keep that compatibility: machine and pane are normalized away below.
		return nil
	}
	if body.standbyPresent && body.Standby != nil {
		if !validReportRelayStandby(*body.Standby) {
			return errLaneRequestInvalid
		}
		// The write path must not persist a standby it would later refuse to
		// promote: require the same machine/pane checks the primary route is
		// held to below, so a failover PUT of standby into machine/pane always
		// succeeds. The hot loader (parseReportRelayRoutes) deliberately keeps
		// the looser validReportRelayStandby-only check above so an operator's
		// hand-edited lanes file is never silently dropped on read.
		if body.Standby.Machine == hubOperatorMachineID || !h.knownLaneMachine(body.Standby.Machine, routes) {
			return errLaneRequestInvalid
		}
		if !validLanePane(body.Standby.Pane) {
			return errLaneRequestInvalid
		}
	}
	if body.Machine == hubOperatorMachineID || !machineIDPattern.MatchString(body.Machine) || !h.knownLaneMachine(body.Machine, routes) {
		return errLaneRequestInvalid
	}
	if !validLanePane(body.Pane) {
		return errLaneRequestInvalid
	}
	return nil
}

func validLanePane(pane string) bool {
	return pane != "" && len(pane) <= 128 && lanePanePattern.MatchString(pane)
}

// countMachineLanes counts the rows one machine owns — the same machine
// field the node scope checks enforce — so the cap sees exactly the rows a
// node could have written itself. A sink has no machine and counts for no
// one.
func countMachineLanes(routes map[string]reportRelayRoute, machine string) int {
	count := 0
	for _, route := range routes {
		if route.Machine == machine {
			count++
		}
	}
	return count
}

func (h *HubServer) knownLaneMachine(machine string, routes map[string]reportRelayRoute) bool {
	if _, configured := h.auth.Load().tokens[machine]; configured {
		return machine != hubOperatorMachineID
	}
	for _, route := range routes {
		if !route.Sink && route.Machine == machine {
			return true
		}
	}
	h.mu.Lock()
	_, connected := h.nodes[machine]
	h.mu.Unlock()
	return connected
}

func (h *HubServer) broadcastLanesChanged(lane, operation string) {
	payload, _ := json.Marshal(struct {
		Lane string `json:"lane"`
		Op   string `json:"op"`
	}{Lane: lane, Op: operation})
	h.broadcast(hubEvent{Kind: "lanes.changed", Payload: payload, Received: lanesBackupNow(h)})
}

func writeLaneJSONError(writer http.ResponseWriter, status int, code string) {
	writeJSON(writer, status, struct {
		Error string `json:"error"`
	}{Error: code})
}

// Guidance for each authority refusal. The lanes API does not write an
// authority lane, so the only next step is the operator's own edit of the
// lanes file on the hub host; each code names what to do about its refusal.
var authorityLaneErrorGuidance = map[string]string{
	"authority_lane_direct_write":       "edit the lanes file on the hub host",
	"authority_lane_policy_unavailable": "restore the --control-plane-lanes policy file",
}

// writeAuthorityLaneError adds a "use" field beside the unchanged "error" key.
func writeAuthorityLaneError(writer http.ResponseWriter, code string) {
	writeJSON(writer, http.StatusConflict, struct {
		Error string `json:"error"`
		Use   string `json:"use"`
	}{Error: code, Use: authorityLaneErrorGuidance[code]})
}

func writeLanesWriteError(writer http.ResponseWriter, err error) {
	code := "lanes_write_failed"
	if errors.Is(err, errLanesWriteInvalid) {
		code = "lanes_invalid"
	} else if errors.Is(err, errLanesWriteUnconfigured) {
		code = "lanes_unconfigured"
	}
	writeLaneJSONError(writer, http.StatusInternalServerError, code)
}

func readLanesFileForWrite(path string) (lanesFileSnapshot, error) {
	info, err := os.Stat(path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return lanesFileSnapshot{Routes: make(map[string]reportRelayRoute)}, nil
		}
		return lanesFileSnapshot{}, fmt.Errorf("%w: stat lanes file: %v", errLanesWriteFailed, err)
	}
	if !info.Mode().IsRegular() {
		return lanesFileSnapshot{}, fmt.Errorf("%w: lanes path is not a regular file", errLanesWriteFailed)
	}
	file, err := os.Open(path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return lanesFileSnapshot{Routes: make(map[string]reportRelayRoute)}, nil
		}
		return lanesFileSnapshot{}, fmt.Errorf("%w: open lanes file: %v", errLanesWriteFailed, err)
	}
	contents, readErr := io.ReadAll(io.LimitReader(file, lanesFileMaxBytes+1))
	closeErr := file.Close()
	if readErr != nil {
		return lanesFileSnapshot{}, fmt.Errorf("%w: read lanes file: %v", errLanesWriteFailed, readErr)
	}
	if closeErr != nil {
		return lanesFileSnapshot{}, fmt.Errorf("%w: close lanes file: %v", errLanesWriteFailed, closeErr)
	}
	if len(contents) > lanesFileMaxBytes {
		return lanesFileSnapshot{}, errLanesWriteInvalid
	}
	routes, control, err := parseReportRelayRoutesForWrite(contents)
	if err != nil {
		return lanesFileSnapshot{}, fmt.Errorf("%w: %v", errLanesWriteInvalid, err)
	}
	if routes == nil {
		routes = make(map[string]reportRelayRoute)
	}
	return lanesFileSnapshot{Bytes: contents, Routes: routes, Control: control, Exists: true}, nil
}

// parseReportRelayRoutesForWrite adds a loss-prevention precondition to the
// best-effort hot loader. Reads may continue omitting semantically invalid
// operator entries, but an unrelated write must never serialize that filtered
// projection over the source file and silently erase them.
func parseReportRelayRoutesForWrite(contents []byte) (map[string]reportRelayRoute, lanesFileControl, error) {
	var source reportRelayRoutes
	if err := json.Unmarshal(contents, &source); err != nil {
		return nil, lanesFileControl{}, err
	}
	control, err := controlFromLanesFile(source.Control)
	if err != nil {
		return nil, lanesFileControl{}, err
	}
	authoritative := source.Routes
	if source.Lanes != nil {
		authoritative = source.Lanes
	}
	routes, err := parseReportRelayRoutes(contents)
	if err != nil {
		return nil, lanesFileControl{}, err
	}
	if len(routes) != len(authoritative) {
		return nil, lanesFileControl{}, errReportRelayRoutesInvalid
	}
	for lane := range authoritative {
		if _, retained := routes[lane]; !retained {
			return nil, lanesFileControl{}, errReportRelayRoutesInvalid
		}
	}
	return routes, control, nil
}

func withLanesFileLock(path string, operation func() error) error {
	lock, err := os.OpenFile(path+".lock", os.O_CREATE|os.O_RDWR, 0600)
	if err != nil {
		return fmt.Errorf("%w: open lanes lock: %v", errLanesWriteFailed, err)
	}
	defer lock.Close()
	if err := lock.Chmod(0600); err != nil {
		return fmt.Errorf("%w: secure lanes lock: %v", errLanesWriteFailed, err)
	}
	if err := unix.Flock(int(lock.Fd()), unix.LOCK_EX); err != nil {
		return fmt.Errorf("%w: lock lanes file: %v", errLanesWriteFailed, err)
	}
	operationErr := operation()
	unlockErr := unix.Flock(int(lock.Fd()), unix.LOCK_UN)
	if operationErr != nil {
		return operationErr
	}
	if unlockErr != nil {
		return fmt.Errorf("%w: unlock lanes file: %v", errLanesWriteFailed, unlockErr)
	}
	return nil
}

// tryWithLanesFileLock is withLanesFileLock without waiting: it takes the
// same lock file and returns false when another holder already has it.
func tryWithLanesFileLock(path string, operation func() error) (bool, error) {
	lock, err := os.OpenFile(path+".lock", os.O_CREATE|os.O_RDWR, 0600)
	if err != nil {
		return false, fmt.Errorf("%w: open lanes lock: %v", errLanesWriteFailed, err)
	}
	defer lock.Close()
	if err := lock.Chmod(0600); err != nil {
		return false, fmt.Errorf("%w: secure lanes lock: %v", errLanesWriteFailed, err)
	}
	if err := unix.Flock(int(lock.Fd()), unix.LOCK_EX|unix.LOCK_NB); err != nil {
		if errors.Is(err, unix.EWOULDBLOCK) || errors.Is(err, unix.EAGAIN) {
			return false, nil
		}
		return false, fmt.Errorf("%w: lock lanes file: %v", errLanesWriteFailed, err)
	}
	operationErr := operation()
	unlockErr := unix.Flock(int(lock.Fd()), unix.LOCK_UN)
	if operationErr != nil {
		return true, operationErr
	}
	if unlockErr != nil {
		return true, fmt.Errorf("%w: unlock lanes file: %v", errLanesWriteFailed, unlockErr)
	}
	return true, nil
}

// encodeLanesFile serializes the route set exactly the way replaceLanesFile
// persists it, so a size check sees the same bytes the file would contain.
func encodeLanesFile(snapshot lanesFileSnapshot) ([]byte, error) {
	var control *lanesFileControl
	if snapshot.Control.shouldPersist() {
		copied := snapshot.Control
		control = &copied
	}
	contents, err := json.MarshalIndent(struct {
		Lanes   map[string]reportRelayRoute `json:"lanes"`
		Control *lanesFileControl           `json:"control,omitempty"`
	}{Lanes: snapshot.Routes, Control: control}, "", "  ")
	if err != nil {
		return nil, fmt.Errorf("%w: encode lanes file: %v", errLanesWriteFailed, err)
	}
	return append(contents, '\n'), nil
}

func (h *HubServer) replaceLanesFile(path string, snapshot lanesFileSnapshot, contents []byte, now time.Time) error {
	// A write whose result would not fit is a refusal, not a malfunction:
	// the caller is over its budget and the current file stays untouched.
	if len(contents) > lanesFileMaxBytes {
		return errLanesFileFull
	}
	if snapshot.Exists {
		createBackup := h.lanesWriteOps.createBackup
		if createBackup == nil {
			createBackup = createLanesBackup
		}
		if err := createBackup(path, snapshot.Bytes, now); err != nil {
			return err
		}
	}

	directory := filepath.Dir(path)
	createTemp := h.lanesWriteOps.createTemp
	if createTemp == nil {
		createTemp = os.CreateTemp
	}
	temporary, err := createTemp(directory, "."+filepath.Base(path)+".tmp-*")
	if err != nil {
		return fmt.Errorf("%w: create lanes temp: %v", errLanesWriteFailed, err)
	}
	temporaryPath := temporary.Name()
	removeTemporary := true
	remove := h.lanesWriteOps.remove
	if remove == nil {
		remove = os.Remove
	}
	defer func() {
		if removeTemporary {
			_ = remove(temporaryPath)
		}
	}()
	if err := temporary.Chmod(0600); err != nil {
		_ = temporary.Close()
		return fmt.Errorf("%w: secure lanes temp: %v", errLanesWriteFailed, err)
	}
	if err := writeAll(temporary, contents); err != nil {
		_ = temporary.Close()
		return fmt.Errorf("%w: write lanes temp: %v", errLanesWriteFailed, err)
	}
	if err := temporary.Sync(); err != nil {
		_ = temporary.Close()
		return fmt.Errorf("%w: sync lanes temp: %v", errLanesWriteFailed, err)
	}
	if err := temporary.Close(); err != nil {
		return fmt.Errorf("%w: close lanes temp: %v", errLanesWriteFailed, err)
	}
	rename := h.lanesWriteOps.rename
	if rename == nil {
		rename = os.Rename
	}
	if err := rename(temporaryPath, path); err != nil {
		return fmt.Errorf("%w: rename lanes temp: %v", errLanesWriteFailed, err)
	}
	removeTemporary = false
	syncDirectoryBestEffort(directory)
	return nil
}

func createLanesBackup(path string, contents []byte, now time.Time) error {
	if now.IsZero() {
		now = time.Now().UTC()
	}
	stamp := now.UTC().Format("20060102T150405.000000000Z")
	var backupPath string
	var backup *os.File
	for attempt := 0; attempt < 10000; attempt++ {
		suffix := stamp + "-" + fmt.Sprintf("%06d", attempt)
		candidate := path + ".bak-" + suffix
		file, err := os.OpenFile(candidate, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
		if errors.Is(err, os.ErrExist) {
			continue
		}
		if err != nil {
			return fmt.Errorf("%w: create lanes backup: %v", errLanesWriteFailed, err)
		}
		backupPath, backup = candidate, file
		break
	}
	if backup == nil {
		return fmt.Errorf("%w: no unique lanes backup name", errLanesWriteFailed)
	}
	removeBackup := true
	defer func() {
		if removeBackup {
			_ = os.Remove(backupPath)
		}
	}()
	if err := backup.Chmod(0600); err != nil {
		_ = backup.Close()
		return fmt.Errorf("%w: secure lanes backup: %v", errLanesWriteFailed, err)
	}
	if err := writeAll(backup, contents); err != nil {
		_ = backup.Close()
		return fmt.Errorf("%w: write lanes backup: %v", errLanesWriteFailed, err)
	}
	if err := backup.Sync(); err != nil {
		_ = backup.Close()
		return fmt.Errorf("%w: sync lanes backup: %v", errLanesWriteFailed, err)
	}
	if err := backup.Close(); err != nil {
		return fmt.Errorf("%w: close lanes backup: %v", errLanesWriteFailed, err)
	}
	removeBackup = false
	if err := rotateLanesBackups(path); err != nil {
		return err
	}
	return nil
}

func rotateLanesBackups(path string) error {
	directory := filepath.Dir(path)
	prefix := filepath.Base(path) + ".bak-"
	entries, err := os.ReadDir(directory)
	if err != nil {
		return fmt.Errorf("%w: list lanes backups: %v", errLanesWriteFailed, err)
	}
	backups := make([]string, 0, len(entries))
	for _, entry := range entries {
		if !strings.HasPrefix(entry.Name(), prefix) {
			continue
		}
		info, err := entry.Info()
		if err != nil {
			return fmt.Errorf("%w: inspect lanes backup: %v", errLanesWriteFailed, err)
		}
		if info.Mode().IsRegular() {
			backups = append(backups, entry.Name())
		}
	}
	sort.Sort(sort.Reverse(sort.StringSlice(backups)))
	if len(backups) <= lanesBackupsKept {
		return nil
	}
	for _, name := range backups[lanesBackupsKept:] {
		if err := os.Remove(filepath.Join(directory, name)); err != nil && !errors.Is(err, os.ErrNotExist) {
			return fmt.Errorf("%w: rotate lanes backups: %v", errLanesWriteFailed, err)
		}
	}
	return nil
}

func writeAll(writer io.Writer, contents []byte) error {
	for len(contents) > 0 {
		written, err := writer.Write(contents)
		if err != nil {
			return err
		}
		if written <= 0 || written > len(contents) {
			return io.ErrShortWrite
		}
		contents = contents[written:]
	}
	return nil
}

func lanesBackupNow(h *HubServer) time.Time {
	if h.now != nil {
		return h.now().UTC()
	}
	return time.Now().UTC()
}
