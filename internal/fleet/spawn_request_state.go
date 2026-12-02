package fleet

// spawnStateKind is how a client treats one request state a hub reports in
// GET /v1/spawns/<id>. The design (hk design/2026-11-13/hub-owned-spawn-queue
// §2) names the state set; today's hub reports only the legacy names, and a
// client learns every name before a hub emits it (hk 4659, decision 254).
type spawnStateKind int

const (
	// spawnUnknown is a state this client has no entry for, such as one a
	// newer hub adds. Status reads it as still in flight; it never fails and never succeeds.
	spawnUnknown spawnStateKind = iota
	// spawnActive is a request still in flight.
	spawnActive
	// spawnParked is queued with no host; it says why, and when the hub looks again.
	spawnParked
	// spawnLanded ends the request phase: the pane is up.
	spawnLanded
	// spawnRefused is a refusal; the exit code is the hub's recorded rc.
	spawnRefused
	// spawnEnded is a request that ended without landing and without a
	// refusal: given_up (its time limit passed) or cancelled.
	spawnEnded
	// spawnUnresolved is deadline_exceeded: the node may still run the job.
	spawnUnresolved
	// spawnReplaced follows a successor request for the same accepted work.
	spawnReplaced
)

// spawnRequestStates is every state name the clients know. Today's hub
// emits accepted, dispatching, succeeded, failed, retryable, reconciling and
// deadline_exceeded (TestHubSpawnExternalStatesUnchanged keeps it so); the
// rest are the design's names.
var spawnRequestStates = map[string]spawnStateKind{
	// today
	"accepted":          spawnActive,
	"dispatching":       spawnActive,
	"reconciling":       spawnActive,
	"succeeded":         spawnLanded,
	"failed":            spawnRefused,
	"retryable":         spawnRefused,
	"deadline_exceeded": spawnUnresolved,
	// design §2
	"waiting":   spawnActive,
	"pending":   spawnActive,
	"parked":    spawnParked,
	"bound":     spawnActive,
	"launching": spawnActive,
	"landed":    spawnLanded,
	"refused":   spawnRefused,
	"given_up":  spawnEnded,
	"cancelled": spawnEnded,
	"lost":      spawnEnded,
	"replaced":  spawnReplaced,
}

func classifySpawnState(state string) spawnStateKind {
	return spawnRequestStates[state]
}

// spawnStatusExit is the exit code `spawn status` reports for a record. A
// request still in flight,
// or in a state this client does not know, exits 85 like the wait's deadline.
func spawnStatusExit(record SpawnStatusRecord) int {
	switch classifySpawnState(record.State) {
	case spawnLanded:
		return 0
	case spawnRefused:
		return spawnRefusalRC(record.RC)
	case spawnEnded:
		return exitWaitLost
	case spawnUnresolved:
		return exitStateConflict
	case spawnReplaced:
		return exitWaitTimeout
	case spawnParked:
		return exitWaitParked
	}
	return exitWaitTimeout
}

// spawnReplayEnded reports a state a replayed submit answers with its terminal
// outcome instead of ACCEPTED (hk 8056). retryable is not here: the hub resumes
// a retryable request on replay and answers with the resumed state, and a
// pending request keeps printing ACCEPTED.
func spawnReplayEnded(state string) bool {
	switch state {
	case "failed", "refused", "given_up", "cancelled", "deadline_exceeded":
		return true
	}
	return false
}

// spawnNeverLanded reports a terminal state in which no pane was started for
// the request, so a submitter-side job directory the hub never held a record
// for may go (job_dir_ttl.go). Today only failed qualifies on the wire; the
// others are the design's terminal states that end without a pane.
func spawnNeverLanded(state string) bool {
	switch state {
	case "failed", "refused", "given_up", "cancelled", "lost", "replaced":
		return true
	}
	return false
}

// SpawnRequestStateKnown reports whether the clients have an entry for state;
// the hub's tests use it to keep every state the hub emits one the clients
// already read.
func SpawnRequestStateKnown(state string) bool {
	_, ok := spawnRequestStates[state]
	return ok
}
