package fleet

import (
	"encoding/json"
	"strings"
)

// A job id an earlier job holds is refused before placement, by the dry run
// and by the submit alike. The hub's 409 names that job, its task, state and
// time, and a free name when it can offer one; jobUsedLine turns that body into
// the one line the CLI prints. See docs/hub-spawn-operations.md (hk 12606).

// jobUsedError is a refusal of a job id an earlier job holds. SubmitSpawn
// returns it as it is: the replay advice a refused submit carries does not
// apply, because a replay of the same job id is refused again.
type jobUsedError struct{ err error }

func (e jobUsedError) Error() string { return e.err.Error() }
func (e jobUsedError) Unwrap() error { return e.err }

// jobUsedPrefix starts every line jobUsedLine returns; the
// refusal table matches on it (refusal.go).
const jobUsedPrefix = "hub refused spawn: job "

// jobUsedLine reads a 409 body and returns the line the CLI prints for a job id
// an earlier job holds. ok is false for any other body, and for a hub that
// sends none of the facts; that body keeps its generic text.
func jobUsedLine(raw []byte) (line string, ok bool) {
	var used struct {
		Error   string `json:"error"`
		Job     string `json:"job"`
		Task    string `json:"used_by_task"`
		State   string `json:"used_state"`
		At      string `json:"used_at"`
		FreeJob string `json:"free_job"`
	}
	if json.Unmarshal(raw, &used) != nil || used.Error != "job_already_claimed" {
		return "", false
	}
	if used.Task == "" && used.State == "" && used.At == "" && used.FreeJob == "" {
		return "", false
	}
	subject := "id"
	if used.Job != "" {
		subject = used.Job
	}
	line = jobUsedPrefix + subject + " is used"
	if used.Task != "" {
		line += " by task " + used.Task
	}
	var facts []string
	if used.State != "" {
		facts = append(facts, "state "+used.State)
	}
	if used.At != "" {
		facts = append(facts, "since "+used.At)
	}
	if len(facts) != 0 {
		line += " (" + strings.Join(facts, ", ") + ")"
	}
	if used.FreeJob != "" {
		line += "; use -l " + used.FreeJob + " for the new work; the brief key, report path and branch follow the name, so rename them too"
	}
	return line, true
}
