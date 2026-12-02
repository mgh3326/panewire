package fleet

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"regexp"
	"strings"
	"time"
)

// `panewire escalate-author` is the hub's half of the review-round rule
// (hk:doc policy/model-families §The escalation ladder, operator decisions 137,
// 146 and 148): mergewake calls it at round 5, the CLI resolves the consult
// seat and the next ladder rung, and the hub starts the author again on the
// same worktree at that rung and records one info event for the design lane.
//
// The wire (agreed with mergewake-design, hk 4264):
//
//	panewire escalate-author --task ID --job JOB --pr owner/repo#N --round N --findings-file PATH
//
// rc 0 means placement and task binding are confirmed; rc 2 is an intact
// refusal, rc 1 reports an ended author or unconfirmed rebind, and rc 124
// reports pending work that the caller must retry (docs/escalate-author.md).

const (
	// escalateAuthorFindingsMax bounds the findings JSON the CLI reads and the
	// hub accepts. mergewake's file is a small JSON array of thread summaries.
	escalateAuthorFindingsMax = 32 << 10
	// escalateAuthorTimeout is the hub call's deadline. The hub closes the old
	// pane and waits for the successor's placement inside it.
	escalateAuthorTimeout = 4 * time.Minute
)

var escalateAuthorPRPattern = regexp.MustCompile(`^[A-Za-z0-9._-]+/[A-Za-z0-9._-]+#[1-9][0-9]*$`)

// EscalateAuthorRequest is the CLI's request to the hub. From* name the rung
// the job record showed, so the hub can refuse a stale request; Profile and
// Effort are the rung to start the author at (empty with Step "" for no_rung).
type EscalateAuthorRequest struct {
	Task                 string `json:"task"`
	Job                  string `json:"job"`
	PR                   string `json:"pr"`
	Round                int    `json:"round"`
	WithdrawReason       string `json:"withdraw_reason,omitempty"`
	Findings             string `json:"findings"`
	Grade                string `json:"grade"`
	FromProfile          string `json:"from_profile"`
	FromEffort           string `json:"from_effort"`
	Profile              string `json:"profile,omitempty"`
	Effort               string `json:"effort,omitempty"`
	Step                 string `json:"step,omitempty"`
	ConsultSeat          string `json:"consult_seat,omitempty"`
	SelectionRefused     bool   `json:"selection_refused,omitempty"`
	SelectionUnavailable bool   `json:"selection_unavailable,omitempty"`
}

// EscalateAuthorResult is the hub's answer: a successor job and rung, or a
// refusal code with the reason.
type EscalateAuthorResult struct {
	Job    string `json:"job,omitempty"`
	Rung   string `json:"rung,omitempty"`
	Code   string `json:"code,omitempty"`
	Reason string `json:"reason,omitempty"`
	// AuthorEnded is true for a refusal that came after the hub closed the
	// author's pane: no author runs on the task, whatever the code says.
	AuthorEnded bool `json:"author_ended,omitempty"`
	// Notified is the hub's notice state for a refusal: owner-lane or none.
	// An empty value (an older hub) prints nothing extra.
	Notified string `json:"notified,omitempty"`
	// ExpiresAt is set on a deferred answer (Code "deferred"): the RFC 3339 UTC
	// time the owed step lapses. Reason then names the deferral.
	ExpiresAt string `json:"expires_at,omitempty"`
}

// escalateDeferredCode is the code of an owed step. Its rc 124 stdout carries
// the token `code=deferred`, which mergewake matches literally to drop its own
// 2 h bound: the hub's expires_at is the only lapse for such a step.
const escalateDeferredCode = "deferred"

// notifiedSuffix is the stable key=value tail a refusal line ends with, so a
// caller can tell from the line alone whether the owner lane got the event
// (docs/escalate-author.md, "Reading the refusals").
func (r EscalateAuthorResult) notifiedSuffix() string {
	if r.Notified == "" {
		return ""
	}
	return " notified=" + r.Notified
}

// EscalateAuthorer is the hub transport surface the command needs.
type EscalateAuthorer interface {
	EscalateAuthor(context.Context, EscalateAuthorRequest) (EscalateAuthorResult, error)
}

// EscalateAuthor posts the request to the hub. It is not retried: the hub
// closes a pane and starts a job, and the operation is idempotent by
// (job, round) on its own, so a lost answer is re-run by the caller's next
// round rather than replayed here.
func (c *hubHTTP) EscalateAuthor(ctx context.Context, request EscalateAuthorRequest) (EscalateAuthorResult, error) {
	status, data, err := c.do(ctx, http.MethodPost, "/v1/jobs/escalate-author", request, escalateAuthorTimeout)
	if err != nil {
		return EscalateAuthorResult{}, err
	}
	var result EscalateAuthorResult
	if json.Unmarshal(data, &result) != nil {
		return EscalateAuthorResult{}, fail(exitConfig, "hub escalate-author answer unreadable (HTTP %d)", status)
	}
	if status != http.StatusOK {
		return result, fail(exitConfig, "hub refused escalate-author (HTTP %d, %s): %s%s", status, result.Code, result.Reason, result.notifiedSuffix())
	}
	return result, nil
}

func (a *App) escalateAuthorCmd(ctx context.Context, args []string) error {
	var task, job, pr, findingsPath, reason string
	withdraw := len(args) > 0 && args[0] == "withdraw"
	if withdraw {
		args = args[1:]
	}
	var round int
	f := flags("escalate-author")
	f.StringVar(&task, "task", "", "task id")
	f.StringVar(&job, "job", "", "the author job to replace")
	f.StringVar(&pr, "pr", "", "owner/repo#number")
	f.IntVar(&round, "round", 0, "the review round that ended without a pass")
	if withdraw {
		f.StringVar(&reason, "reason", "", "pr_closed or pr_merged")
	} else {
		f.StringVar(&findingsPath, "findings-file", "", "JSON array of findings")
	}
	if e := f.Parse(args); e != nil {
		return fail(exitUsage, "%v", e)
	}
	if f.NArg() > 0 {
		return fail(exitUsage, "escalate-author takes no positional arguments")
	}
	if !isNumeric(task) {
		return fail(exitUsage, "escalate-author needs --task TASK_ID")
	}
	if !validID(job) {
		return fail(exitUsage, "escalate-author needs --job JOB")
	}
	if !escalateAuthorPRPattern.MatchString(pr) {
		return fail(exitUsage, "escalate-author needs --pr owner/repo#N")
	}
	if round < 1 {
		return fail(exitUsage, "escalate-author needs --round N (N >= 1)")
	}
	if withdraw {
		if reason != "pr_closed" && reason != "pr_merged" {
			return fail(exitUsage, "escalate-author withdraw needs --reason pr_closed or pr_merged")
		}
		result, err := a.sendEscalateAuthor(ctx, EscalateAuthorRequest{Task: task, Job: job, PR: pr, Round: round, WithdrawReason: reason})
		if err != nil {
			return err
		}
		switch result.Code {
		case "withdrawn", "bound", "already_ended", "unknown":
			fmt.Fprintf(a.Out, "code=%s\n", result.Code)
			return nil
		default:
			return fail(exitConfig, "unexpected escalate-author withdraw answer: %q", result.Code)
		}
	}
	findings, err := readEscalateFindings(findingsPath)
	if err != nil {
		return err
	}
	record, err := a.escalateAuthorJobRecord(ctx, job)
	if err != nil {
		return err
	}
	grade, scale, err := TaskMarker(ctx, task)
	if err != nil {
		return err
	}
	from := LadderPick{
		Profile: str(record, "profile"),
		Effort:  str(record, "effort"),
		Pool:    str(record, "pool"),
		Family:  str(record, "family"),
		ModelID: str(record, "model"),
	}
	if from.Profile == "" {
		return fail(exitConfig, "job %s record names no profile; restore its hk record before escalating", job)
	}
	request := EscalateAuthorRequest{
		Task: task, Job: job, PR: pr, Round: round, Findings: findings, Grade: grade,
		FromProfile: from.Profile, FromEffort: from.Effort,
	}
	replay := ladderStepReplayed(record, round)
	step, ok, err := a.NextLadderRung(ctx, from, grade, scale)
	if err != nil && !replay {
		if exitCode(err) == exitConfig {
			request.SelectionUnavailable = true
		} else {
			request.SelectionRefused = true
		}
	}
	// A replay of a step that already ended the job asks the hub to finish or
	// re-report it; the hub reads the successor's rung from its own record, so
	// a ladder that no longer resolves is not a refusal here.
	consultFamily := from.Family
	if ok && err == nil && !replay {
		request.Profile, request.Effort, request.Step = step.Pick.Profile, step.Pick.Effort, step.Kind
		consultFamily = step.Pick.Family
	}
	if consult, err := a.ConsultSeat(ctx, grade, str(record, "owner_lane"), consultFamily, scale); err == nil {
		request.ConsultSeat = consult.Profile + "@" + firstNonempty(consult.Effort, "default")
	} else {
		a.warn("consult seat not resolved: %v", err)
	}
	result, err := a.sendEscalateAuthor(ctx, request)
	if err != nil {
		return err
	}
	if result.Code != "" {
		if result.Code == escalateDeferredCode {
			// The stdout line is the contract: mergewake matches code=deferred byte for byte.
			fmt.Fprintf(a.Out, "PENDING code=%s reason=%s expires_at=%s\n", escalateDeferredCode, result.Reason, result.ExpiresAt)
			return fail(exitTimeout, "deferred: the author is not ready for the ladder step; retry the same request before expires_at %s", result.ExpiresAt)
		}
		if result.Code == "pending" {
			return fail(exitTimeout, "%s: %s%s", result.Code, result.Reason, result.notifiedSuffix())
		}
		if result.Code == "rebind_unconfirmed" || result.Code == "parent_ended" {
			return fail(exitFailure, "%s: %s%s", result.Code, result.Reason, result.notifiedSuffix())
		}
		if result.AuthorEnded {
			return fail(exitFailure, "%s: %s (the author's pane was closed; no confirmed author runs on task %s)%s", result.Code, result.Reason, task, result.notifiedSuffix())
		}
		return fail(exitUsage, "%s: %s%s", result.Code, result.Reason, result.notifiedSuffix())
	}
	if !validID(result.Job) {
		return fail(exitConfig, "hub escalate-author returned no job")
	}
	fmt.Fprintf(a.Out, "ESCALATED job=%s rung=%s\n", result.Job, result.Rung)
	return nil
}

func (a *App) sendEscalateAuthor(ctx context.Context, request EscalateAuthorRequest) (EscalateAuthorResult, error) {
	hub, err := a.hub()
	if err != nil {
		return EscalateAuthorResult{}, err
	}
	escalator, ok := hub.(EscalateAuthorer)
	if !ok {
		return EscalateAuthorResult{}, fail(exitConfig, "hub transport cannot escalate an author; upgrade the configured transport")
	}
	return escalator.EscalateAuthor(ctx, request)
}

// escalateAuthorJobRecord reads the author's job record, which names the rung
// the step starts from. It judges nothing else: whether the job is live (a
// completed record is not a dead author: the first READY completes it and the
// author goes on fixing the PR, hk 5521), ended by an earlier step of this
// round, ended another way or bound to another task is the hub's call, because
// only the hub's refusal files a lane event for the owner. A CLI refusal here
// would be an rc 2 no lane ever hears of.
func (a *App) escalateAuthorJobRecord(ctx context.Context, job string) (map[string]any, error) {
	store, err := a.jobStore()
	if err != nil {
		return nil, err
	}
	record, err := store.Get(ctx, job)
	if err != nil {
		return nil, fail(exitUsage, "job %s has no readable record: %v", job, err)
	}
	return record, nil
}

// readEscalateFindings reads mergewake's findings file: a JSON array of
// finding objects, bounded and valid UTF-8. An unreadable or malformed file
// refuses before anything reaches the hub.
func readEscalateFindings(path string) (string, error) {
	if path == "" {
		return "", fail(exitUsage, "escalate-author needs --findings-file PATH")
	}
	data, err := os.ReadFile(path)
	if err != nil {
		return "", fail(exitUsage, "findings file unreadable: %v", err)
	}
	if len(data) > escalateAuthorFindingsMax {
		return "", fail(exitUsage, "findings file is %d bytes; the limit is %d", len(data), escalateAuthorFindingsMax)
	}
	var findings []json.RawMessage
	if json.Unmarshal(data, &findings) != nil {
		return "", fail(exitUsage, "findings file is not a JSON array")
	}
	text := strings.TrimSpace(string(data))
	if text == "" {
		return "", fail(exitUsage, "findings file is empty")
	}
	return text, nil
}
