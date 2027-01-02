package fleet

import (
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/mgh3326/handoffkeep/client"

	"github.com/mgh3326/panewire/internal/arbiter"
	"github.com/mgh3326/panewire/internal/durable"
	"github.com/mgh3326/panewire/internal/jobowner"
	"github.com/mgh3326/panewire/internal/loginscreen"
)

type Spawn struct {
	// hubSuccessorEligible is supplied only by the hub for an unpinned
	// request within its bounded successor budget.
	hubSuccessorEligible bool
	// hubRetryHost is the host the hub's own verified-cleanup retry pinned,
	// copied from Submission.RetryHost by ValidateSubmission. Nothing parses
	// into it; validateContainment accepts exactly this host without an
	// operator reference.
	hubRetryHost string
	// registeredLane is the hub lane row the spawn created for its pane. A
	// failed spawn that closes the pane removes the row with it.
	registeredLane                                                                                                                                                                         *Job
	requestedLocal                                                                                                                                                                         bool
	CWD, Profile, Prompt, Workspace, Label, T, Job, Owner, Effort, Role, Lane, Parent, Task, ParentJob, Host, Report, ExecutionLane, OperatorRequest, RequestedBy, Purpose, ReportRelative string
	OwnerNotify, OverrideReason, Containment, Urgency                                                                                                                                      string
	// Expires is --expires: the request's time limit (hk 4660). It travels as
	// Submission.ExpiresSeconds, never in the node's args.
	Expires string `json:"-"`
	// SplitReason is --split-reason: why the spawn's hk task cannot be split.
	// The submitting host records it in the task's hk document (split_reason.go);
	// it never travels to the hub or the node.
	SplitReason string `json:"-"`
	// CheckoutOrigin, CheckoutCommit and CheckoutRef are --checkout-origin,
	// --checkout-commit and --checkout-ref: the pinned checkout a spec spawn
	// names so the submitting host holds no checkout at all (hk 4738). They
	// are submitter input only; the wire carries Repository.Checkout.
	CheckoutOrigin, CheckoutCommit, CheckoutRef string `json:"-"`
	// CheckoutExclude and CheckoutInclude are the repeatable
	// --checkout-exclude and --checkout-include of a sparse spec checkout (hk
	// 5098): the paths left out of the node's worktree, and the changed paths
	// kept in it. They are valid only with the spec above and travel as
	// Repository.Checkout.Exclude/Include.
	CheckoutExclude, CheckoutInclude []string `json:"-"`
	// hubExpiresAt is the absolute request expiry the hub sent with a
	// node-delivered spawn (hk 4747). The own spawn writes it into its
	// job.spawned receipt as expires_at, which the node's pane sweep reads to
	// end a reviewer or consult past its real limit. Zero when the hub named
	// none: the receipt then carries the role's default.
	hubExpiresAt time.Time
	// checkoutMode is what the node prepared for this spawn's checkout spec
	// ("sparse", "full" or "branch", hk 5098, hk 5118). The job.spawned record
	// carries it; it
	// never parses out of the args, since the node's own prepare decided it.
	checkoutMode string
	// launchDir is the directory a node hands the launcher (bindNodeSpawn). Zero
	// for a local spawn. It never parses out of the args: a bound one is the
	// node's own resolution after prepare (hk 6431).
	launchDir LaunchDir
	// ReviewPass is the explicit review pass ("1".."9") of a reviewer spawn. It
	// names the pass in the operation and in RoleKey; a reviewer holds no
	// reservation (hk 4737), so it widens no slot. panewire never parses it out
	// of a label.
	ReviewPass                                   string   `json:"review_pass,omitempty"`
	After                                        []string `json:"-"`
	Keep, DupOK, Bypass, DryRun, AllowEscalation bool
	Inherited, ParentFamily                      string
	// Tags lists the capability tags a host must carry and ExcludeHosts the
	// hosts placement must not pick. Delegated marks a spawn delivered by
	// another initiator. Sel carries the selection decision record; all four
	// are initiator-local and never cross the delegation wire.
	Tags         string `json:"-"`
	ExcludeHosts string `json:"-"`
	// ExcludePools lists the quota pools placement must not pick for this one
	// request (--exclude-pool). Like ExcludeHosts it is a standing exclusion,
	// not a pin: it needs no containment.
	ExcludePools string `json:"-"`
	// AuthorFamily and BuilderJob name the author's family and job for a
	// reviewer whose builder job ran on another host, so its
	// metadata is not readable here (--parent-job needs local metadata).
	AuthorFamily string         `json:"-"`
	BuilderJob   string         `json:"-"`
	Delegated    bool           `json:"-"`
	Sel          map[string]any `json:"-"`
	// route is the routing decision that admitted this spawn (auto
	// selection or admitPinnedProfile); launch admission reads its
	// family_effort opt-in. Initiator-local like Sel.
	route *routing
	// ownerOmitted records that the command line carried no --owner. Spawn then
	// resolves the owner from the task's hk project instead of inheriting a
	// caller lane. A Spawn built in-process leaves it false.
	ownerOmitted bool
	// parentJobExplicit records that the command line itself carried a
	// non-empty --parent-job, as opposed to a parent filled from ARBITER_JOB.
	// Only the flag parser sets it; the hub closes a replaced parent's pane
	// only for an explicit request (hk 5195, docs/config.md).
	parentJobExplicit bool
	// laneUnregistered is set once hub lane registration failed after its
	// retry; the execution receipt names it.
	laneUnregistered bool
	// laneError is the bounded, redacted reason of the last failed lane
	// registration, kept in the receipt and the LANE_UNREGISTERED notice.
	laneError string
	// Grade is the task grade a caller states itself (--grade), used instead
	// of the "(grade X, Tn" marker in the bound task's title.
	Grade string `json:"-"`
	// ConsultStamp is the consult stamp a planned seat carries
	// (--consult-stamp): the selection selPlan.consultStamp wrote before the
	// planner pinned the seat. attachSelection merges it into the record's
	// selection, so the job's placement record states the asker's grade and
	// family, the floor asked and used, and the fallback, exactly as an
	// auto-selected consult's record does (hk 4875). Only the hub's consult
	// planner writes it.
	ConsultStamp map[string]string `json:"-"`
	// E6Arm is the resolved experiment marker (<canon>@<effort>): the value a
	// hub submission carried, else this process's environment. It travels to
	// the node as --e6-arm and is recorded on the job.
	E6Arm string `json:"-"`
	// e6ArmLocked marks a spawn whose marker is already authoritative — a hub
	// submission (ValidateSubmission) or a node-delivered spawn
	// (bindNodeSpawn). Its process environment never fills an empty E6Arm;
	// only a local panewire spawn resolves PANEWIRE_E6_ARM/SCOPEFUEL_E6_ARM.
	e6ArmLocked bool
	// delegatedTags is the request's tags as an SSH delegation carries them
	// beside its envelope (delegatedTagsEnv): the job.spawned receipt records
	// them, and placement never reads them.
	delegatedTags   string
	failedHarnesses []string
	autoSelected    bool
	requestedEffort string
	// RoutingRole and AccountKey bind delegated admission to the selection.
	RoutingRole string `json:"routing_role,omitempty"`
	AccountKey  string `json:"account_key,omitempty"`
	// AccountWeeklyUsed is the chosen account's 7d used share at selection
	// time. The hub's bind re-checks occupancy under the account's lock
	// against this figure, so two concurrent admissions on a nearly spent
	// account admit exactly one (hk 5124). Nil when the selection held no
	// reading for the account.
	AccountWeeklyUsed *float64 `json:"account_weekly_used,omitempty"`
	// FreshTTLS is the shared-quota freshness window, in seconds, under which
	// the placing host admitted AccountKey. The executing host rechecks the
	// account with the same window, so one reading cannot be fresh at plan
	// time and stale at spawn time only because the two hosts set (or
	// default) fresh_ttl_s differently.
	FreshTTLS int64 `json:"fresh_ttl_s,omitempty"`
	// SelHost is the host host-first selection admitted the account on;
	// placement tries it first among hosts in the same load bucket.
	// TaskGrade is the grade placement checks against a host's grades
	// list, empty for consult.
	SelHost   string `json:"-"`
	TaskGrade string `json:"-"`
	placement *placementDecision
	// replacedRung is the parent job a --parent-job spawn resolved in this
	// process. A ladder step writes its row from it (outcome_ladder.go).
	replacedRung *Job
}

var containmentPattern = regexp.MustCompile(`^hk:[1-9][0-9]{0,8}$`)

func validateContainment(s Spawn) error {
	if s.Containment != "" && !containmentPattern.MatchString(s.Containment) {
		return fail(exitUsage, "invalid containment: expected hk:<task id>")
	}
	if s.Delegated {
		return nil
	}
	hostPinned := s.Host != "" && s.Host != "auto" && s.Host != "local" && !s.requestedLocal
	// The hub's verified-cleanup retry re-pins the host its own stored
	// outcome named; that is not a submitter's placement pin.
	if s.hubRetryHost != "" && s.Host == s.hubRetryHost {
		hostPinned = false
	}
	pinned := (s.Profile != "" && s.Profile != "auto") || hostPinned
	// --exclude-host is not gated: standing exclusions (mergewake keeps
	// reviewers off its own host on every spawn) are policy, not containment
	// (operator re-decision 2026-11-05, hk 2963).
	if pinned && s.Containment == "" && strings.TrimSpace(s.OperatorRequest) == "" {
		return fail(exitUsage, "containment_required: placement pin requires authorization")
	}
	return nil
}

// retiredLeadSeatPointer is the one line `--role builder` and `panewire lead`
// are refused with: lead is no longer a seat panewire spawns.
const retiredLeadSeatPointer = "the delegated lead seat is retired (--role builder, panewire lead): lead is an operator-opened session that works through subagents; see the rstack wake and robin-mode skills"

var reviewPassPattern = regexp.MustCompile(`^[1-9]$`)

// RoleKey is the hub's reservation key for a spawn bound to a task: one
// holder per (task, role), and per review pass when --review-pass is set. Every
// reader and writer of spawn_reservations.task_role builds the key here.
// Stored keys without a pass stay "task:role". No reviewer key is stored any
// more (hk 4737); the key remains for a caller that names one, and for the
// stored keys an older hub wrote.
func (s Spawn) RoleKey() string {
	return SpawnRoleKey(s.Task, s.Role, s.ReviewPass)
}

// HoldsTaskRole reports whether the hub reserves a task:role key for the
// spawn. Every writer and reader of spawn_reservations.task_role asks here. A
// consult seat works beside the task's claimant and never takes the one-holder
// slot, so a consult pair can share one task (hk 4568). A reviewer holds no
// slot either (hk 4737): reviews are independent work on one task, and a slot
// only turns a dead reviewer into a refusal for every later attempt. Two
// reviewers of one (task, pass) place side by side; a replay is still matched
// by its request id.
func (s Spawn) HoldsTaskRole() bool {
	return s.Task != "" && s.ParentJob == "" && !s.consultTask() && s.Role != "reviewer"
}

// SpawnRoleKey is RoleKey for a caller that holds the parts, not a Spawn.
func SpawnRoleKey(task, role, pass string) string {
	key := task + ":" + role
	if pass != "" {
		key += ":p" + pass
	}
	return key
}

func parseSpawn(args []string) (Spawn, error) {
	return parseSpawnIgnoring(args, nil)
}

// retiredWaitRule is the refusal for --wait and --wait-timeout (hk 7328): spawn
// submits and returns; the caller reads the request or waits for its notice.
const retiredWaitRule = "spawn submits and returns; end the turn on ACCEPTED; read `panewire spawn status REQUEST_ID` or wait for the SPAWNED / SPAWN_FAILED notice"

// refuseRetiredWaitFlags refuses --wait and --wait-timeout by name before any
// other argument is read, so `work` refuses before it asks hk for the task and
// no spawn receipt or hub call happens. It stops at "--". A value that is
// exactly "-wait" or "--wait" is refused too; no brief path or prompt has that
// shape.
func refuseRetiredWaitFlags(args []string) error {
	for _, arg := range args {
		if arg == "--" {
			return nil
		}
		if !strings.HasPrefix(arg, "-") {
			continue
		}
		name, _, _ := strings.Cut(strings.TrimLeft(arg, "-"), "=")
		if name == "wait" || name == "wait-timeout" {
			return fail(exitUsage, "%s", retiredWaitRule)
		}
	}
	return nil
}

// readSpawnFlags is the spawn flag grammar: it reads args into a Spawn that
// holds the pre-parse defaults and returns it before any value is checked.
// parseSpawnIgnoring checks the values afterwards and ParseSpawnIdentity reads
// only the names, so both read one argv the same way. The returned flag set
// says which flags were passed and what was left over; consultStamp is the raw
// --consult-stamp value.
func readSpawnFlags(args, ignored []string) (Spawn, string, *flag.FlagSet, error) {
	if err := refuseRetiredWaitFlags(args); err != nil {
		return Spawn{}, "", nil, err
	}
	s := Spawn{Role: "implementer", Host: "auto"}
	var consultStamp string
	f := flags("spawn")
	f.Var((*repeatedStringFlag)(&s.After), "after", "start condition (repeatable)")
	// A sparse checkout's two lists are repeatable and carry patterns rather
	// than ordinary names, so they parse apart from the string flags above.
	f.Var((*repeatedStringFlag)(&s.CheckoutExclude), "checkout-exclude", "path or pattern left out of the checkout (repeatable)")
	f.Var((*repeatedStringFlag)(&s.CheckoutInclude), "checkout-include", "changed path kept in the checkout (repeatable)")
	for _, p := range []struct {
		k string
		v *string
	}{{"c", &s.CWD}, {"m", &s.Profile}, {"profile", &s.Profile}, {"p", &s.Prompt}, {"w", &s.Workspace}, {"l", &s.Label}, {"t", &s.T}, {"job", &s.Job}, {"owner", &s.Owner}, {"effort", &s.Effort}, {"role", &s.Role}, {"lane", &s.Lane}, {"parent", &s.Parent}, {"task", &s.Task}, {"parent-job", &s.ParentJob}, {"host", &s.Host}, {"report", &s.Report}, {"L", &s.ExecutionLane}, {"operator-request", &s.OperatorRequest}, {"requested-by", &s.RequestedBy}, {"purpose", &s.Purpose}, {"report-relative", &s.ReportRelative}, {"tags", &s.Tags}, {"exclude-host", &s.ExcludeHosts}, {"exclude-pool", &s.ExcludePools}, {"override-reason", &s.OverrideReason}, {"split-reason", &s.SplitReason}, {"containment", &s.Containment}, {"expires", &s.Expires}, {"urgency", &s.Urgency}, {"owner-notify", &s.OwnerNotify}, {"author-family", &s.AuthorFamily}, {"builder-job", &s.BuilderJob}, {"e6-arm", &s.E6Arm}, {"checkout-origin", &s.CheckoutOrigin}, {"checkout-commit", &s.CheckoutCommit}, {"checkout-ref", &s.CheckoutRef}} {
		f.StringVar(p.v, p.k, *p.v, "")
	}
	f.StringVar(&s.Grade, "grade", "", "task grade (implementer or consult)")
	f.StringVar(&s.ReviewPass, "review-pass", "", "review pass 1..9 (reviewer only)")
	f.StringVar(&consultStamp, "consult-stamp", "", "planned consult selection stamp (hub planner only)")
	f.StringVar(&s.Workspace, "workspace", "", "local herdr workspace")
	f.BoolVar(&s.Keep, "keep", false, "")
	f.BoolVar(&s.DupOK, "job-dup-ok", false, "")
	f.BoolVar(&s.Bypass, "task-hk-bypass", false, "")
	f.BoolVar(&s.DryRun, "dry-run", false, "")
	f.BoolVar(&s.AllowEscalation, "allow-escalation", false, "")
	// A flag the set already defines keeps its meaning: an ignored name is one
	// the set no longer has.
	for _, name := range ignored {
		if f.Lookup(name) == nil {
			f.String(name, "", "")
		}
	}
	if e := f.Parse(args); e != nil {
		return s, consultStamp, f, fail(exitUsage, "%v", e)
	}
	return s, consultStamp, f, nil
}

// defaultJob names the job of a spawn that passed no --job: its -l label.
func (s *Spawn) defaultJob() {
	if s.Job == "" {
		s.Job = s.Label
	}
}

// parseSpawnIgnoring parses args exactly as parseSpawn does, with each name in
// ignored accepted as a flag that takes one value and is then dropped. A
// stored submission.json is read this way: a spawn flag retired since the
// receipt was written was legal when it was written, and the receipt names a
// job and its report paths rather than a spawn (hk 4627). The flag grammar is
// still the only reader, so a retired flag's name counts as a flag only where
// the grammar starts one — not where it is another flag's value.
func parseSpawnIgnoring(args, ignored []string) (Spawn, error) {
	s, consultStamp, f, e := readSpawnFlags(args, ignored)
	if e != nil {
		return s, e
	}
	s.ownerOmitted = !flagPassed(f, "owner")
	s.parentJobExplicit = flagPassed(f, "parent-job") && s.ParentJob != ""
	if flagPassed(f, "containment") && s.Containment == "" {
		return s, fail(exitUsage, "invalid containment: expected hk:<task id>")
	}
	if f.NArg() != 0 {
		return s, fail(exitUsage, "unexpected spawn arguments")
	}
	if flagPassed(f, "review-pass") && (s.Role != "reviewer" || !reviewPassPattern.MatchString(s.ReviewPass)) {
		return s, fail(exitUsage, "--review-pass N (1..9) is accepted only with --role reviewer")
	}
	if flagPassed(f, "consult-stamp") {
		// The planner pins the seat it selected, so the stamp belongs to a
		// pinned consult only; an auto-selected consult's own record already
		// carries it (hk 4875).
		if s.Role != "consult" || s.Profile == "" || s.Profile == "auto" {
			return s, fail(exitUsage, "--consult-stamp goes with a pinned --role consult")
		}
		stamp, err := parseConsultStamp(consultStamp)
		if err != nil {
			return s, fail(exitUsage, "--consult-stamp: %v", err)
		}
		s.ConsultStamp = stamp
	}
	if _, err := ParseStartConditions(s.After, s.Task); err != nil {
		return s, fail(exitUsage, "%v", err)
	}
	if flagPassed(f, "expires") {
		if _, err := parseSpawnExpires(s.Expires); err != nil {
			return s, fail(exitUsage, "%v", err)
		}
	}
	s.defaultJob()
	// A spec spawn names its worktree instead of holding one; refuse a bad or
	// half-given spec here, where every caller reads the flag name (hk 4738).
	if _, _, err := s.checkoutSpec(); err != nil {
		return s, err
	}
	if s.Role == "builder" {
		return s, fail(exitUsage, "%s", retiredLeadSeatPointer)
	}
	// An operator request records the operator-request purpose so receipts and
	// placement see the request's purpose when --purpose is omitted.
	if s.OperatorRequest != "" && s.Purpose == "" {
		s.Purpose = "operator-request"
	}
	if flagPassed(f, "grade") && topRoutingRole(s.Role) {
		s.Grade = strings.ToUpper(s.Grade)
		if _, ok := gradeOrder[s.Grade]; !ok {
			return s, fail(exitUsage, "--grade needs C|B|A|A+|S|S+|SS")
		}
	}
	return s, nil
}

// e6Arm resolves the experiment marker for a spawn. A value the spawn
// carries wins; a locked spawn (a hub submission or a node-delivered spawn,
// whose marker is already authoritative) keeps an empty marker empty; every
// other spawn reads the environment exactly as a local spawn always has. It
// never invents a marker.
func (a *App) e6Arm(carried string, locked bool) string {
	if locked {
		return carried
	}
	return firstNonempty(carried, a.envOr("PANEWIRE_E6_ARM", "SCOPEFUEL_E6_ARM"))
}

// ValidE6Arm reports whether arm is the experiment marker for canon: canon@
// for a rung whose catalog effort is empty, or canon@<effort>. Submission, the
// dry run and the node all call it. It checks the form only; the seat gate
// decides whether the rung the marker names is armed.
func ValidE6Arm(arm, canon string) bool {
	at := strings.IndexByte(arm, '@')
	if at <= 0 || arm[:at] != canon || strings.ContainsAny(arm, " \t\r\n") {
		return false
	}
	effort := arm[at+1:]
	return effort == "" || validID(effort)
}

type Task struct {
	ID        any            `json:"id"`
	Title     string         `json:"title"`
	State     string         `json:"state"`
	ClaimedBy string         `json:"claimed_by"`
	Refs      map[string]any `json:"refs"`
	Project   string         `json:"project"`
	CreatedAt string         `json:"created_at"`
	Priority  any            `json:"priority"`
	// Expected is the task's expected duration ("24h0m0s"); nil when unset.
	// The headroom key reads it (select_headroom.go).
	Expected *string `json:"expected"`
	// Kind is the task's kind ("implement", "research"); "" when unset. The
	// split reason rule reads it (split_check.go).
	Kind string `json:"kind"`
}

// unlinkedReviewer is a reviewer that names the author's family but no
// builder job: it reviews a task it neither inherits nor claims, so several
// passes can run on the same task.
// unlinkedReviewer reads the resolved fields that cross the ssh envelope
// (ParentFamily, Inherited, ParentJob); AuthorFamily/BuilderJob do not, so a
// test of those would read false on the receiving host.
func (s Spawn) unlinkedReviewer() bool {
	return s.Role == "reviewer" && s.ParentFamily != "" && s.Inherited == "" && s.ParentJob == ""
}

// resolvedRoutingRole is the routing role the spawn's resolved fields name:
// the selection's RoutingRole (resolve only), else the spawn role, which is
// its own routing role. It reads the fields that cross the hub and ssh
// envelopes.
func (s Spawn) resolvedRoutingRole() string {
	return firstNonempty(s.RoutingRole, s.Role)
}

// consultTask reports whether the spawn's seat is a consult seat. Only the seat
// role decides: an implementer seat that resolve routes as consult still takes
// the implementer's exclusive claim, because the override is not tied to the
// seat (hk 3709 review). A consult works beside the task's claimant and never
// takes the task's exclusive claim.
func (s Spawn) consultTask() bool {
	return s.Role == "consult"
}

// consultNamesAuthor is a consult that names its author's family and nothing
// else: the shape the hub's planner sends (hk 4868). It is bound to a task,
// not to the author's job, so it binds no builder job and no parent job.
func consultNamesAuthor(s Spawn) bool {
	return s.Role == "consult" && s.AuthorFamily != "" && s.BuilderJob == "" && s.ParentJob == "" && s.Task != ""
}

// taskPrecheck reads the task over hk HTTP (hkGetTask) and refuses a spawn
// the task cannot take. --bypass covers an hk the precheck cannot reach or
// that errs, never an answer it cannot read (errHKUnreadable).
func (a *App) taskPrecheck(ctx context.Context, s Spawn) (client.Task, bool, error) {
	t, err := hkGetTask(ctx, s.Task)
	if errors.Is(err, errHKUnreadable) {
		return t, false, fail(exitConfig, "unreadable task precheck")
	}
	if err != nil {
		if strings.Contains(err.Error(), "not_found") {
			return t, false, fail(exitUsage, "task does not exist")
		}
		if s.Bypass {
			return t, true, nil
		}
		return t, false, fail(exitConfig, "task precheck unavailable: %s", hkErrText(err))
	}
	if t.State == "" {
		return t, false, fail(exitConfig, "unreadable task precheck")
	}
	if !hkTaskIDIs(t, s.Task) {
		return t, false, fail(exitConfig, "task response ID mismatch")
	}
	return t, false, taskTakesSpawn(t, s)
}

// taskTakesSpawn refuses a spawn the task cannot take: it is in a state that
// ends or parks the work, or is bound to another job or claimant. An
// inherited spawn and an unlinked reviewer take any task; a consult takes a
// live task without its exclusive claim.
func taskTakesSpawn(t client.Task, s Spawn) error {
	if s.Inherited != "" || s.unlinkedReviewer() {
		return nil
	}
	if slices.Contains([]string{"merged", "dropped", "hold", "needs_decision"}, t.State) {
		return fail(exitUsage, "task unavailable: %s", t.State)
	}
	if s.consultTask() {
		return nil
	}
	if j := t.Refs.JobID; j != "" && j != s.Job {
		return fail(exitUsage, "task bound to another job")
	}
	if t.Refs.JobID == "" && t.ClaimedBy != "" && t.ClaimedBy != s.Label {
		return fail(exitUsage, "task has another claimant without a job binding")
	}
	return nil
}

// taskMarkerGrade is the grade the task title's (grade X, Tn) marker names,
// or s.Grade when the spawn carries one. A marker whose scale differs from
// --t, or no marker where one is required, refuses the spawn. A bypassed
// precheck and a consult need none.
func taskMarkerGrade(t client.Task, s Spawn, bypassed bool) (string, error) {
	if s.Grade != "" {
		return s.Grade, nil
	}
	if m := taskMarker.FindStringSubmatch(t.Title); m != nil {
		if strings.ToUpper(m[2]) != s.T {
			return "", fail(exitSeatRefused, "task scale does not match --t")
		}
		return strings.ToUpper(m[1]), nil
	}
	if !bypassed && !topRoutingRole(s.RoutingRole) {
		return "", fail(exitSeatRefused, "task title lacks (grade X, Tn marker")
	}
	return "", nil
}

// replacesParent reports whether this inherited spawn can take the parent's
// place on its task. Only an implementer seat can: a reviewer or consult
// works beside the parent, even one that has completed, and must not take the
// task and its review routing away.
// It reads the fields that cross the hub and ssh envelopes.
func (s Spawn) replacesParent() bool {
	if s.Inherited == "" || s.Inherited == s.Job {
		return false
	}
	return s.resolvedRoutingRole() == "implementer"
}

// parentJob returns the parent job of jobID, read from the job store or the
// local ledger.
func (a *App) parentJob(ctx context.Context, jobID string) string {
	if jobID == "" {
		return ""
	}
	if store, err := a.jobStore(); err == nil {
		if rec, err := store.Get(ctx, jobID); err == nil {
			if p := str(rec, "parent_job"); p != "" {
				return p
			}
		}
	}
	if local, err := a.job(jobID); err == nil && local.Inherited != "" {
		return local.Inherited
	}
	if events, err := a.events(jobID); err == nil {
		for _, ev := range events {
			if p := str(ev.Payload, "inherited_from"); p != "" {
				return p
			}
		}
	}
	return ""
}

// isAncestorJob reports whether ancestor is an ancestor of descendant along
// the parent_job chain.
func (a *App) isAncestorJob(ctx context.Context, ancestor, descendant string) bool {
	if ancestor == "" || descendant == "" || ancestor == descendant {
		return false
	}
	curr := descendant
	visited := map[string]bool{curr: true}
	for i := 0; i < 32; i++ {
		p := a.parentJob(ctx, curr)
		if p == "" || visited[p] {
			return false
		}
		if p == ancestor {
			return true
		}
		visited[p] = true
		curr = p
	}
	return false
}

// rebindInherited moves the task to this job when the task is still bound to
// its parent job or an ancestor of the parent along the --parent-job chain,
// whatever state the parent is in, and returns the job.task_link status. A
// spawn that inherits its parent's task as an implementer seat replaces the
// parent: the task's claim and refs.job_id move to the successor, so
// everything that routes by the task binding (lane events, mergewake FINDINGS)
// reaches the job that is working. A parent that is still live loses its claim
// the same way; its pane is left alone. When the task is still bound to an
// earlier job in the same chain, it is rebound from that ancestor. The spawn
// has landed by now, so a failure is recorded on ev and never returned.
// Rule: docs/config.md, "--parent-job".
func (a *App) rebindInherited(ctx context.Context, s Spawn, task client.Task, ev map[string]any) string {
	refused := func(why string) string {
		a.warn("task %s stays bound to job %s: %s", s.Task, s.Inherited, why)
		ev["rebind_error"] = strings.ToValidUTF8(clip(why, 240), "")
		return "inherited"
	}
	bound := task.Refs.JobID
	if bound == "" {
		return refused("task has no job binding")
	}
	if bound == s.Job {
		// An earlier attempt of this request rebound the task and then failed.
		return "rebound"
	}
	fromJob := s.Inherited
	if bound != s.Inherited {
		if a.isAncestorJob(ctx, bound, s.Inherited) {
			fromJob = bound
			ev["rebound_from"] = bound
		} else {
			ev["bound_job"] = bound
			return refused("task bound to another job")
		}
	}
	// The parent's state names the rebind in hk's audit trail and on the link
	// event. It does not decide it: hk's own rule (an active task bound to the
	// parent) is the gate, so a parent that escalated or is still live is
	// replaced like a completed one.
	state := ""
	if store, e := a.jobStore(); e == nil {
		if parent, e := store.Get(ctx, s.Inherited); e == nil {
			state = str(parent, "state")
		}
	}
	reason := "respawn continues parent job " + s.Inherited
	if state != "" {
		ev["parent_state"] = state
		reason = "respawn continues " + state + " parent job " + s.Inherited
	}
	t, e := hkRebindTask(ctx, s.Task, fromJob, s.Job, s.Label, reason)
	if e == nil && t.ClaimedBy == s.Label && t.Refs.JobID == s.Job {
		return "rebound"
	}
	var httpErr *client.HTTPError
	if e != nil && errors.As(e, &httpErr) && httpErr.Status >= 400 && httpErr.Status < 500 {
		lookup, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
		defer cancel()
		current, lookupErr := hkGetTask(lookup, s.Task)
		if lookupErr == nil {
			if current.Refs.JobID == s.Job && current.ClaimedBy == s.Label {
				return "rebound"
			}
			newFrom := current.Refs.JobID
			if newFrom != fromJob && (newFrom == s.Inherited || a.isAncestorJob(lookup, newFrom, s.Inherited)) {
				t, retryErr := hkRebindTask(lookup, s.Task, newFrom, s.Job, s.Label, reason)
				if retryErr == nil && t.ClaimedBy == s.Label && t.Refs.JobID == s.Job {
					ev["rebound_from"] = newFrom
					return "rebound"
				}
				confirm, cancelConfirm := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
				latest, rereadErr := hkGetTask(confirm, s.Task)
				cancelConfirm()
				if rereadErr != nil {
					ev["rebind_confirmation_failed"] = true
				}
				if rereadErr == nil {
					if latest.Refs.JobID == s.Job && latest.ClaimedBy == s.Label {
						ev["rebound_from"] = newFrom
						return "rebound"
					}
					if latest.Refs.JobID != "" && latest.Refs.JobID != s.Job {
						ev["bound_job"] = latest.Refs.JobID
					}
					if latest.ClaimedBy != "" {
						ev["claimed_by"] = latest.ClaimedBy
					}
				}
				retryWhy := "unconfirmed"
				if retryErr != nil {
					retryWhy = hkErrText(retryErr)
				}
				return refused("task rebind refused: " + retryWhy)
			}
			if current.Refs.JobID != "" && current.Refs.JobID != fromJob {
				ev["bound_job"] = current.Refs.JobID
			}
		}
		return refused("task rebind refused: " + hkErrText(e))
	}
	// An unreadable or lost response may have committed the write. Check hk
	// under a fresh bounded context before attempting the conditional write once more.
	confirm, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
	defer cancel()
	current, err := hkGetTask(confirm, s.Task)
	if err == nil && current.Refs.JobID == s.Job && current.ClaimedBy == s.Label {
		return "rebound"
	}
	if err == nil {
		targetFrom := fromJob
		if current.Refs.JobID == s.Inherited || a.isAncestorJob(confirm, current.Refs.JobID, s.Inherited) {
			targetFrom = current.Refs.JobID
		}
		if current.Refs.JobID == targetFrom {
			t, e = hkRebindTask(confirm, s.Task, targetFrom, s.Job, s.Label, reason)
			if e == nil && t.ClaimedBy == s.Label && t.Refs.JobID == s.Job {
				ev["rebound_from"] = targetFrom
				return "rebound"
			}
		}
	}
	if err == nil && current.Refs.JobID != fromJob && current.Refs.JobID != s.Job {
		ev["bound_job"] = current.Refs.JobID
	}
	return refused("unconfirmed")
}

// finishTaskTakeover runs only after the successor is committed, so a failed
// spawn never needs a compensating remote write. It moves the task binding,
// then the lane route the task's findings use. See docs/config.md.
func (a *App) finishTaskTakeover(ctx context.Context, s *Spawn, task client.Task, owner, hint, pane, machine string) {
	ev := map[string]any{"task_id": s.Task, "job_id": s.Job, "inherited_from": s.Inherited}
	uncancelled := context.WithoutCancel(ctx)
	takeover, cancelTakeover := context.WithTimeout(uncancelled, 20*time.Second)
	status := a.rebindInherited(takeover, *s, task, ev)
	cancelTakeover()
	ctx, cancelOutcome := context.WithTimeout(uncancelled, 10*time.Second)
	defer cancelOutcome()
	ev["status"] = status
	if e := a.event(ctx, s.Job, "job.task_rebind", ev); e != nil {
		a.warn("job %s: task rebind event not recorded: %v", s.Job, e)
	}
	if status == "rebound" {
		fromJob := firstNonempty(str(ev, "rebound_from"), s.Inherited)
		a.noteReplaced(ctx, *s, str(ev, "rebound_from"))
		laneCtx, cancelLane := context.WithTimeout(uncancelled, 20*time.Second)
		defer cancelLane()
		a.takeOverLane(laneCtx, s, hint, owner, fromJob, pane, machine)
		return
	}
	// The task stayed with its holder, so there is no predecessor route to
	// take over; the pane still registers under its own label.
	laneCtx, cancelLane := context.WithTimeout(uncancelled, 20*time.Second)
	defer cancelLane()
	a.registerOwnLane(laneCtx, s, owner, pane, machine)
	reason := str(ev, "rebind_error")
	id := sha256.Sum256([]byte(s.Job))
	noticeHint := "; rebind manually"
	if ev["rebind_confirmation_failed"] == true {
		noticeHint = "; the bind may already have committed; check handoffkeep tasks show " + s.Task + " before rebinding by hand"
	}
	text := fmt.Sprintf("[panewire] TASK_REBIND_FAILED job=%s task=%s reason=%s%s", s.Job, s.Task, reason, noticeHint)
	notice, cancelNotice := context.WithTimeout(uncancelled, 10*time.Second)
	defer cancelNotice()
	r := a.call(notice, "panewire", "emit", "--kind", "lane.event", "--lane", owner, "--type", "automation-failed", "--event-id", fmt.Sprintf("task-rebind-failed-%x", id[:]), "--text", text, "--inbox-root", filepath.Dir(a.Jobs))
	if r.Code != 0 {
		a.warn("task rebind notice failed (exit %d)", r.Code)
	}
}

// takeoverLaneName is the lane a takeover write offers: the task's routing
// lane, which is the name its findings are already addressed to, else the
// spawn's own label. The hub substitutes the row the predecessor's pane holds,
// so this name never authorizes moving a different row. If the hub cannot
// prove the predecessor's route, takeOverLane reports the refusal and the
// successor registers its own label.
func takeoverLaneName(s Spawn, task client.Task) string {
	if laneNamePattern.MatchString(task.Lane) {
		return task.Lane
	}
	return s.Label
}

// takeOverLane moves the lane row the predecessor job holds onto this pane, so
// the lane a task's findings are addressed to follows the takeover. A refusal
// is expected when the lane the task names is not the predecessor's row (a
// design task's lane stays on the design pane); the successor then registers
// its own label as any spawn does. The outcome is recorded, never returned:
// the spawn has landed.
func (a *App) takeOverLane(ctx context.Context, s *Spawn, hint, owner, predecessor, pane, machine string) {
	registration, e := a.registerLaneWithRetry(ctx, lanePutRequest{Lane: hint, Machine: machine, Pane: pane, Job: s.Job, Parent: owner, Role: s.Role, Takeover: predecessor})
	if e == nil {
		a.recordLaneRegistered(ctx, s, registration, pane, predecessor)
		return
	}
	reason := laneFailureReason(e)
	fmt.Fprintf(a.Out, "lane %s not moved: %s\n", hint, reason)
	if laneRefused(e) {
		_ = a.event(ctx, s.Job, "job.lane_takeover_failed", map[string]any{"lane": hint, "takeover_job": predecessor, "reason": reason})
	} else {
		a.warn("lane takeover for job %s task %s failed: %v", s.Job, s.Task, e)
	}
	a.registerOwnLane(ctx, s, owner, pane, machine)
}

// registerOwnLane registers the pane's own label, the write every spawn makes
// when no lane is taken over.
func (a *App) registerOwnLane(ctx context.Context, s *Spawn, owner, pane, machine string) {
	registration, e := a.registerLaneWithRetry(ctx, lanePutRequest{Lane: s.Label, Machine: machine, Pane: pane, Job: s.Job, Parent: owner, Role: s.Role})
	if e != nil {
		s.laneUnregistered = true
		s.laneError = laneFailureReason(e)
		_ = a.event(ctx, s.Job, "job.lane_registration_failed", map[string]any{"lane": s.Label, "lane_error": s.laneError})
		return
	}
	a.recordLaneRegistered(ctx, s, registration, pane, "")
}

// recordLaneRegistered keeps the published row on the spawn and records it in
// the job's events. A takeover spawn reaches here after job.spawned, so this
// event is where its receipt gains a lane.
func (a *App) recordLaneRegistered(ctx context.Context, s *Spawn, registration laneRegistration, pane, takeover string) {
	s.registeredLane = &Job{HubLane: registration.Lane, Machine: registration.Machine, Pane: pane, Role: s.Role}
	s.laneUnregistered, s.laneError = false, ""
	fields := map[string]any{"hub_lane": registration.Lane, "hub_lane_machine": registration.Machine, "pane_id": pane}
	if takeover != "" {
		fields["takeover_job"] = takeover
	}
	if e := a.event(ctx, s.Job, "job.lane_registered", fields); e != nil {
		a.warn("job %s: lane registration event not recorded: %v", s.Job, e)
	}
}

// noteReplaced records on the parent's job ledger that this job took its task,
// when the parent's ledger is on this host. It runs once the successor has
// landed, never before: a failed spawn never takes the task, and the parent's
// ledger must not say it was replaced. hk's job record has no successor
// field, and it never rewrites a terminal record, so the ledger is the parent's
// own record of the takeover. A parent on another host keeps no note here: the
// event would create a ledger for a job this host never ran. Writing it once is
// enough, so a replay of the same spawn finds it and stops.
func (a *App) noteReplaced(ctx context.Context, s Spawn, from ...string) {
	fromJob := ""
	if len(from) > 0 {
		fromJob = from[0]
	}
	a.recordReplaced(ctx, s.Inherited, s.Job, s.Task)
	if fromJob != "" && fromJob != s.Inherited {
		a.recordReplaced(ctx, fromJob, s.Job, s.Task)
	}
}

func (a *App) recordReplaced(ctx context.Context, targetJob, replacedBy, taskID string) {
	events, e := a.events(targetJob)
	if e != nil {
		return
	}
	for _, ev := range events {
		if ev.Kind == "job.replaced" && str(ev.Payload, "replaced_by") == replacedBy {
			return
		}
	}
	if e := a.event(ctx, targetJob, "job.replaced", map[string]any{"replaced_by": replacedBy, "task_id": taskID}); e != nil {
		a.warn("job %s: replaced_by note not recorded: %v", targetJob, e)
	}
}

// hkRebindTask moves the task's job link from fromJob to toJob over hk HTTP.
// A refusal (such as wrk_receipt_required) is the server's error code.
// An answer the CLI path's parser cannot read is errHKUnreadable.
func hkRebindTask(ctx context.Context, task, fromJob, toJob, by, reason string) (client.Task, error) {
	return hkTaskCall(task, func(c client.Client, id int64) (client.Task, error) {
		return c.RebindTaskJob(ctx, id, fromJob, toJob, by, reason)
	})
}

// taskLinkedTo reports whether hk's task record already binds the task to
// the job (refs.job_id). A task that cannot be read counts as not linked.
func (a *App) taskLinkedTo(ctx context.Context, task, job string) bool {
	t, err := hkGetTask(ctx, task)
	return err == nil && job != "" && hkTaskIDIs(t, task) && t.Refs.JobID == job
}

type taskClaimFailure struct{ reason string }

func (e *taskClaimFailure) Error() string { return e.reason }

// hkClaimTask claims the task for label, linked to job, over hk HTTP. An
// answer the CLI path's parser cannot read is errHKUnreadable.
func hkClaimTask(ctx context.Context, task, label, job string) (client.Task, error) {
	return hkTaskCall(task, func(c client.Client, id int64) (client.Task, error) {
		return c.ClaimTask(ctx, id, label, job, "")
	})
}

// hkClaimRefused reports whether a claim error is a refusal a bypassed spawn
// must not ignore: its text names a conflict or a refusal, as the hk CLI's
// stderr did. The CLI reworded invalid_context — a server that predates
// job_id claims — as "claim_job_id_rejected: server refused the claim", so
// that code counts too.
func hkClaimRefused(err error) bool {
	text := err.Error()
	return strings.Contains(text, "conflict") || strings.Contains(text, "refused") || client.ErrorCode(err) == "invalid_context"
}

func (a *App) taskLink(ctx context.Context, s Spawn, task client.Task, bypassed bool) error {
	ev := map[string]any{"task_id": s.Task, "job_id": s.Job, "claimed_by": s.Label, "inherited_from": s.Inherited}
	status := "inherited"
	var claimFailure *taskClaimFailure
	if s.replacesParent() {
		ev["takeover"] = "pending"
	} else if s.unlinkedReviewer() || (s.Inherited == "" && s.consultTask()) {
		// No claim: the task stays bound to whatever it was bound to.
		status = "unlinked"
	} else if s.Inherited == "" {
		t, err := hkClaimTask(ctx, s.Task, s.Label, s.Job)
		if err != nil && !errors.Is(err, errHKUnreadable) {
			if !bypassed || !s.Bypass || hkClaimRefused(err) {
				if a.taskLinkedTo(ctx, s.Task, s.Job) {
					// hk already binds the task to this job (a design session
					// rebound it before the spawn): nothing to link (hk 3426).
					status = "already_linked"
				} else {
					claimFailure = &taskClaimFailure{reason: fmt.Sprintf("task claim exited with status %d", hkCLIErrorExit)}
					status = "failed"
				}
			} else {
				status = "bypassed"
			}
		} else {
			// hk answered: an answer that cannot be read did not confirm
			// the binding, and --bypass does not cover it.
			if err != nil || slices.Contains([]string{"merged", "dropped", "hold", "needs_decision"}, t.State) || t.ClaimedBy != s.Label || t.Refs.JobID != s.Job {
				claimFailure = &taskClaimFailure{reason: "task claim did not confirm claimed_by and refs.job_id"}
				status = "failed"
			} else {
				status = "linked"
			}
		}
	}
	ev["status"] = status
	if claimFailure != nil {
		ev["reason"] = claimFailure.reason
	}
	if err := a.event(ctx, s.Job, "job.task_link", ev); err != nil {
		return err
	}
	if claimFailure != nil {
		return claimFailure
	}
	return nil
}
func (a *App) Spawn(ctx context.Context, s Spawn) (err error) {
	a.hubSpawnLost = false
	startedAdmission := time.Now()
	admissionRecorded := false
	defer func() {
		if !admissionRecorded {
			a.stage("placement", startedAdmission)
		}
	}()
	// Keep every herdr operation and lane identity on the same session.
	if a.HerdrSession == "" {
		a.HerdrSession = firstNonempty(os.Getenv("HERDR_SESSION"), "default")
	}
	if s.Workspace == "" {
		s.Workspace = str(a.Config.Local, "workspace")
		if s.Delegated && s.Workspace == "" {
			return fail(exitConfig, "WORKSPACE_UNCONFIGURED: set hosts.<host>.workspace or executing local.workspace")
		}
	}
	s.placement = &placementDecision{}
	defer func() {
		if a.ObserveReceipt != nil {
			x := s.placement.execution
			a.ObserveReceipt(ExecutionReceipt{CWD: s.CWD, Label: s.Label, Job: s.Job, Host: x.Host, Pane: x.PaneID, Profile: firstNonempty(x.Profile, s.Profile), Model: x.Model, Pool: x.Pool, AccountKey: x.AccountKey, Kind: x.Kind, Role: firstNonempty(x.Role, s.Role), LaneUnregistered: s.laneUnregistered, CheckoutMode: s.checkoutMode})
		}
	}()

	defer func() {
		if errors.Is(err, ErrHubPlacementBound) || errors.Is(err, ErrHubPlacementDeferred) {
			return
		}
		// A quota wait is not a terminal refusal. Preserve a host attempt if
		// this pass already contacted one, but do not emit refusal events.
		if errors.Is(err, ErrQuotaRefreshPending) {
			if s.placement.contactedHost != "" || s.placement.started {
				a.finishPlacement(ctx, s, err)
			}
			return
		}
		if a.Parks == nil || err == nil || !a.Parks(err) {
			a.spawnEvents(s, err)
		}
		a.finishPlacement(ctx, s, err)
	}()
	// A hub-submitted spec spawn has no local cwd: the node prepares its
	// worktree from Repository.Checkout and the pane starts there (hk 4738).
	// Every other spawn needs a cwd this host can read.
	cwdMissing := s.CWD == "" && (a.Repository == nil || a.Repository.Checkout == nil)
	if cwdMissing || s.Prompt == "" || s.Label == "" || !slices.Contains([]string{"T0", "T1", "T2", "T3"}, s.T) {
		if cwdMissing && s.CheckoutOrigin != "" {
			return fail(exitUsage, "%s runs through the hub: configure [hub] hub_url, or pass -c to spawn from a local checkout", checkoutSpecFlags)
		}
		return fail(exitUsage, "spawn requires -c -p -l --t T0..T3; supply the missing flags (workspace defaults to executing local.workspace)")
	}
	if !validID(s.Job) || !validID(s.Label) || !slices.Contains(spawnRoles, s.Role) {
		return fail(exitUsage, "invalid job, label or role")
	}
	// One jobs-inbox directory holds one job. Refuse a case-only collision
	// before admission spends or a claim creates jobs/<id>/events (hk 4824).
	// Local, node and --parent-job spawns all arrive here; the claim added
	// below this flow's read-only check is the atomic half.
	if e := checkJobDirCase(a.Jobs, s.Job); e != nil {
		return e
	}
	if s.Task != "" && s.ParentJob != "" {
		return fail(exitUsage, "--task and --parent-job are exclusive")
	}
	if s.E6Arm == "" {
		s.E6Arm = a.e6Arm("", s.e6ArmLocked)
	}
	if err := validateContainment(s); err != nil {
		return err
	}
	resolved, aliasErr := a.resolveHost(s.Host)
	if aliasErr != nil {
		return aliasErr
	}
	if resolved != s.Host {
		fmt.Fprintf(a.Out, "host_alias=%s machine=%s\n", s.Host, resolved)
		s.Host = resolved
	}
	// A pinned hub host sends these flags to a node, whose own argument rule
	// refuses the whole job.spawn on a mismatch. Refuse here so a dry-run names
	// the flag before admission answers for another reason. A local or ssh host
	// never sees the hub wire, and an auto placement decides its host later.
	if str(a.Config.Hosts[s.Host], "via") == "hub" {
		if reason := hubSpawnArgRefusal(a.Jobs, s); reason != "" {
			return fail(exitUsage, "hub spawn: %s", reason)
		}
	}
	autoSel := s.Profile == "" || s.Profile == "auto"
	s.autoSelected = autoSel
	s.requestedEffort = s.Effort
	if !s.Delegated && (!autoSel || s.Host != "auto") && strings.TrimSpace(s.OverrideReason) == "" {
		return fail(exitUsage, "explicit -m or --host requires --override-reason")
	}
	if s.Urgency != "" && !slices.Contains([]string{"normal", "urgent"}, s.Urgency) {
		return fail(exitUsage, "--urgency must be normal or urgent")
	}
	if !ValidOwnerNotify(s.OwnerNotify) {
		return fail(exitUsage, "--owner-notify must be final or never")
	}
	if s.AuthorFamily != "" || s.BuilderJob != "" {
		switch {
		case consultNamesAuthor(s):
			// The author's family rides ParentFamily, as a --parent-job consult's
			// does: an auto-selected seat excludes that family, and the job's
			// consult stamp records it as asker_family. A consult inherits no job
			// and no claim.
			s.ParentFamily = s.AuthorFamily
		default:
			parentBoundReviewer := s.Role == "reviewer" && s.ParentJob != ""
			// A top-level reviewer may name the author's family and builder job.
			// A parent-linked reviewer successor keeps that metadata while its
			// parent job supplies the predecessor lineage and task binding.
			if s.AuthorFamily == "" || (s.BuilderJob == "" && s.Role != "reviewer") || (s.BuilderJob != "" && !validID(s.BuilderJob)) || s.ParentJob != "" && !parentBoundReviewer || s.Task == "" && !parentBoundReviewer || s.Role != "reviewer" {
				return fail(exitUsage, "--author-family and --builder-job go together (--author-family alone only with --role reviewer or consult); a reviewer successor may pair them with --parent-job, otherwise use --task; a consult takes no --builder-job")
			}
			if s.BuilderJob != "" && s.Report == "" && s.ReportRelative == "" {
				return fail(exitUsage, "--builder-job requires --report")
			}
			s.ParentFamily = s.AuthorFamily
			if !parentBoundReviewer {
				s.Inherited = s.BuilderJob
			}
		}
	}
	if s.ParentJob == "" && s.Task == "" {
		s.ParentJob = os.Getenv("ARBITER_JOB")
		if s.ParentJob == "" {
			s.Task = os.Getenv("HK_TASK_ID")
		}
	}
	authorFamily := s.ParentFamily
	if s.ParentJob != "" {
		j, e := a.resolveParent(ctx, s.ParentJob)
		if errors.Is(e, errJobNotFound) {
			return &parentJobNotFound{fail(exitStateConflict, "parent job %s not found: --parent-job must name an existing job", s.ParentJob)}
		}
		if e != nil {
			return fail(exitStateConflict, "parent metadata unreadable: %v", e)
		}
		s.Task = j.Task
		s.Inherited = s.ParentJob
		s.replacedRung = &j
		authorFamily = a.jobBuilderFamily(j)
		if s.Role == "reviewer" && s.AuthorFamily != "" {
			authorFamily = s.AuthorFamily
		}
		if s.Owner == "" && !s.ownerOmitted {
			s.Owner = j.Owner
		}
		s.ParentFamily = authorFamily
		if s.Report == "" && s.ReportRelative == "" {
			return fail(exitUsage, "--parent-job requires --report")
		}
	}
	if s.ParentJob == "" && authorFamily == "" && topRoutingRole(s.resolvedRoutingRole()) {
		// A consult's author is the job it runs in even when --task names the
		// task; resolve reads the same job (hk 4572).
		family, e := a.askerBuilderFamily(ctx)
		if e != nil {
			return e
		}
		authorFamily, s.ParentFamily = family, family
	}
	if s.ownerOmitted {
		if e := a.resolveOwner(ctx, &s); e != nil {
			return e
		}
	}
	if !regexp.MustCompile(`^[0-9]+$`).MatchString(s.Task) {
		return fail(exitUsage, "spawn requires a numeric task binding")
	}
	if _, e := parseTags(s.Tags); e != nil {
		return e
	}
	excluded, e := a.excludedHostNames(s.ExcludeHosts)
	if e != nil {
		return e
	}
	if _, e := parsePools(s.ExcludePools); e != nil {
		return e
	}
	if forced := s.Host; forced != "auto" {
		if forced == "local" {
			forced = a.machine()
		}
		if slices.Contains(excluded, forced) {
			return fail(exitUsage, "--host %s is excluded by --exclude-host", s.Host)
		}
	}
	brief, e := a.readBrief(ctx, s.Prompt, 0)
	if e != nil {
		return e
	}
	if len(strings.TrimSpace(string(brief))) == 0 {
		return fail(exitUsage, "brief is empty")
	}
	selEffort := ""
	if autoSel {
		sel, e := a.selectProfile(ctx, s)
		if sel != nil {
			s.Sel = sel.record()
		}
		if s.DryRun && s.Sel != nil {
			b, _ := encode(s.Sel)
			fmt.Fprintf(a.Out, "urgency=%s source=%s tiers=%s\n", sel.req.urgency, sel.req.urgencySource, strings.Join(sel.order, ">"))
			fmt.Fprintf(a.Out, "selection=%s\n", b)
		}
		if e != nil {
			return e
		}
		s.Profile = sel.chosen.seatName
		s.AccountKey, s.RoutingRole, s.SelHost, s.route = sel.chosen.accountKey, sel.req.route.role, sel.chosen.host, sel.req.route
		selEffort = sel.chosen.row.Effort
		if selEffort != "" {
			s.Effort = selEffort
		}
	} else {
		if e := a.admitPinnedProfile(ctx, &s); e != nil {
			return e
		}
	}
	// An unknown -m seat can never admit anywhere: refuse before placement
	// burns a remote round on hosts that must all answer rc70.
	if _, ok := a.Policy.Profiles[s.Profile]; !ok {
		return fail(exitConfig, "missing seat policy for %s", s.Profile)
	}
	if s.DryRun && s.Host == "auto" {
		a.warn("dry-run plans from this host; the hub coordinator places the real spawn from its own host list and may choose another node")
	}
	var placementRec map[string]any
	if s.Host != "local" {
		handled, rec, e := a.place(ctx, s, string(brief))
		a.stage("placement", startedAdmission)
		admissionRecorded = true
		if e != nil {
			return e
		}
		if handled {
			a.finishPlacement(ctx, s, nil)
			return nil
		}
		placementRec = rec
	}
	if s.Workspace == "" {
		return fail(exitConfig, "WORKSPACE_UNCONFIGURED: set local.workspace on the executing host or pass -w WORKSPACE_ID")
	}
	// A dry run starts nothing, so disabled local spawns do not refuse its preview.
	if !s.DryRun && !boolean(a.Config.Local, "spawn", true) {
		return fail(exitLocalDisabled, "local spawns disabled")
	}
	// A bound launch directory is final: the node already resolved the -L lane,
	// and joining it here would follow whatever is at that path now (hk 6431).
	if !s.launchDir.bound {
		cwd, e := filepath.Abs(expand(s.CWD))
		if e != nil {
			return e
		}
		s.CWD = cwd
	}
	if s.ExecutionLane != "" {
		if s.ExecutionLane != "live" && s.ExecutionLane != "mock" {
			return fail(exitUsage, "-L must be live or mock")
		}
		if !s.launchDir.bound {
			lane := filepath.Join(s.CWD, s.ExecutionLane)
			if info, e := os.Stat(lane); e == nil && info.IsDir() {
				s.CWD = lane
			}
		}
	}
	if info, e := os.Stat(s.CWD); e != nil || !info.IsDir() {
		return fail(exitUsage, "cwd is not a directory")
	}
	if s.ReportRelative != "" {
		if filepath.IsAbs(s.ReportRelative) || strings.Contains(s.ReportRelative, "..") {
			return fail(exitUsage, "unsafe report-relative")
		}
		s.Report = filepath.Join(a.Jobs, s.ReportRelative)
	}
	if s.Report != "" {
		if e := safeReport(a.Jobs, s.Job, firstNonempty(s.ParentJob, s.Inherited), s.Report); e != nil {
			return e
		}
	}
	seat, ok := a.Policy.Profiles[s.Profile]
	if !ok {
		return fail(exitConfig, "missing seat policy for %s", s.Profile)
	}
	effort := s.Effort
	if effort == "" {
		effort = seat.Effort
	}
	if seat.Pin && effort != seat.Effort {
		return fail(exitSeatRefused, "profile pins effort %s", seat.Effort)
	}
	task, bypassed, e := a.taskPrecheck(ctx, s)
	if e != nil {
		return e
	}
	grade, e := taskMarkerGrade(task, s, bypassed)
	if e != nil {
		return e
	}
	s.TaskGrade = grade
	if s.Sel != nil && s.Sel["requested"] == nil {
		s.Sel["requested"] = map[string]any{"grade": grade, "role": s.Role, "t": s.T, "effort": effort}
	}
	if s.DryRun {
		// A dry run takes the seat gate a real spawn takes (the catalog row and
		// Seat.Check, E6 marker included) and nothing after it: no gate receipt,
		// lease, hub reservation or pane.
		if seat.Capability != "standard" && !capability(a.readinessStates(ctx), a.machine(), a.Config.Local, seat.Capability) {
			return fail(exitConfig, "host %s lacks capability %s", a.machine(), seat.Capability)
		}
		// A pinned seat takes the launch-row gate here. An auto pick was
		// already resolved from the catalog by selectProfile, which this
		// dry run does not repeat.
		if !autoSel {
			if _, e := a.checkSpawnAdmission(ctx, s, seat, a.spawnQuotaRequest(s, seat, effort), effort, selEffort, grade, authorFamily, autoSel, a.machine(), a.Config.Local); e != nil {
				return e
			}
		}
		payload, e := a.prepareBrief(s, seat, Launch{Effort: firstNonempty(s.Effort, seat.Effort)}, string(brief))
		if e != nil {
			return e
		}
		a.dryRunLine(a.machine(), s, payload)
		return nil
	}
	launch, gate, e := a.admitLaunch(ctx, s, seat, effort, selEffort, grade, authorFamily, autoSel)
	if e != nil {
		return e
	}
	payload, e := a.prepareBrief(s, seat, launch, string(brief))
	if e != nil {
		return e
	}
	granted, e := admissionGate(seat.gateName(), s.AccountKey, launch.Pool, gate)
	if e != nil {
		return ledgerFail(e, "lease")
	}
	committed := false
	configuredWorkspace := s.Workspace
	var createdWorkspaces []*createdWorkspace
	if !s.DryRun {
		resolved, made, resolveErr := a.resolveWorkspace(ctx, s.Workspace)
		if resolveErr != nil {
			return resolveErr
		}
		s.Workspace = resolved
		if made != nil {
			createdWorkspaces = append(createdWorkspaces, made)
		}
	}
	// A workspace this spawn created stays alive on the tab it created there. On
	// failure remove that tab only; another spawn that adopted the workspace by
	// label keeps its own tab, and herdr closes the workspace with its last tab.
	defer func() {
		if committed || len(createdWorkspaces) == 0 {
			return
		}
		cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
		defer cancel()
		for _, w := range createdWorkspaces {
			if e := a.closeCreatedWorkspace(cleanup, w); e != nil {
				a.warn("created workspace cleanup failed; close tab %s (workspace %s) on the executing host: %v", w.tab, w.workspace, e)
			}
		}
	}()
	if s.AccountKey == "" {
		var receipt struct {
			ReadingKey string `json:"reading_account_key"`
		}
		if json.Unmarshal([]byte(gate), &receipt) == nil && receipt.ReadingKey != "" {
			if !validAccountKey(receipt.ReadingKey) || accountPool(receipt.ReadingKey) != firstNonempty(launch.Pool, gatePool(gate)) {
				return fail(exitConfig, "quota receipt reading account does not match the launch pool")
			}
			s.AccountKey = receipt.ReadingKey
		} else {
			key, _ := a.remoteAccount(ctx, firstNonempty(launch.Pool, gatePool(gate)), a.machine(), a.Config.Local, "")
			s.AccountKey = key
		}
	}
	a.stampSelection(&s, a.machine())
	s.placement.execution = PlacementExecution{Host: a.machine(), Family: seat.Family, Model: launch.ModelID, Role: placementRole(s), Profile: s.Profile, Pool: firstNonempty(launch.Pool, gatePool(gate)), AccountKey: placementAccount(s.AccountKey)}
	owner := s.Owner
	if owner == "" {
		owner = "default"
	}
	claim := arbiter.Claim{Job: s.Job, AgentLabel: s.Label, Lane: owner, T: s.T, Role: "implementer", TaskID: s.Task, TaskInheritedFrom: s.Inherited}
	if s.Bypass {
		claim.TaskLinkOverride = "declared"
	}
	// The hk job claim runs on the executing host before the local claim:
	// 409 job_id_taken refuses with the same exit 74, and hk down fails
	// closed like the task claim.
	if !admissionRecorded {
		a.stage("placement", startedAdmission)
		admissionRecorded = true
	}
	// Reserve the id's identity no-clobber before the first hk or local write.
	// Two launchers that reached here together both passed the read-only check
	// above; this link admits exactly one of them and the other refuses with
	// the winner's exact id (hk 4824).
	if e = claimJobDirIdentity(a.Jobs, s.Job); e != nil {
		return e
	}
	// The job's operation lock is the one hand-off between this spawn and a
	// `done` from its pane: held from before the claim that starts the attempt
	// until the spawn is published and its watcher started, or its failure
	// cleanup has recorded the attempt's end. A fast pane's `done` waits here and
	// then sees the spawn's own job.spawned, never a half-finished attempt
	// (hk 5174).
	unlockOperation, e := a.holdJobOperation(ctx, s.Job)
	if e != nil {
		return e
	}
	defer unlockOperation()
	startedClaim := time.Now()
	if e = a.claimJobRecord(ctx, s); e != nil {
		a.stage("claim", startedClaim)
		return e
	}
	a.stage("claim", startedClaim)
	retrySafe := true
	// keptPane is the pane a failed cleanup left open; the job is then marked
	// cleanup_pending with its id.
	keptPane := ""
	ownedClaim := false
	hadPool := false
	defer func() {
		// A duplicate loses to a live spawn of the same id (an identical hk
		// claim replays as claimed); its record belongs to that spawn, so a
		// duplicate never marks it lost.
		var ee *ExitError
		if err != nil && !committed && !(errors.As(err, &ee) && ee.Code == exitDuplicate) {
			if retrySafe {
				if ownedClaim && !hadPool {
					if e := a.ledger().ReleaseClaim(context.WithoutCancel(ctx), s.Job); e != nil {
						retrySafe = false
						a.warn("claim cleanup failed: %v", e)
					}
				}
				if retrySafe && !a.hubSpawnLost {
					a.markSpawnRetryable(context.WithoutCancel(ctx), s.Job)
				}
			}
			if a.ObserveRetryable != nil {
				a.ObserveRetryable(retrySafe)
			}
			if !retrySafe {
				a.markSpawnUncertain(context.WithoutCancel(ctx), s.Job, keptPane)
			}
		}
	}()
	// The local ledger arbitrates concurrent duplicate claims on this host;
	// never infer a free job from pane status.
	startedLocalClaim := time.Now()
	_, e = a.ledger().Claim(ctx, claim)
	a.stage("claim", startedLocalClaim)
	if e != nil && arbiter.Code(e) == arbiter.ExitDuplicate {
		d, de := a.durable(ctx, s.Job)
		if de != nil {
			return fail(exitStateConflict, "duplicate job state unreadable")
		}
		if d.State == "released" {
			claim.ReclaimReleased = true
			startedLocalClaim = time.Now()
			_, e = a.ledger().Claim(ctx, claim)
			a.stage("claim", startedLocalClaim)
		} else if !s.DupOK {
			return fail(exitDuplicate, "active duplicate job %s", s.Job)
		} else {
			a.warn("--job-dup-ok used for %s", s.Job)
			if e = a.event(ctx, s.Job, "job.duplicate_override", map[string]any{"label": s.Label}); e != nil {
				return e
			}
			e = nil
		}
	}
	if e != nil {
		return ledgerFail(e, "claim")
	}
	ownedClaim = true
	if !s.Delegated {
		if placementRec == nil {
			tags, _ := parseTags(s.Tags)
			placementRec = map[string]any{"source": "forced", "tags": tags, "profile": s.Profile, "host": a.machine()}
		}
		a.attachSelection(placementRec, s)
		if e = a.event(ctx, s.Job, "job.placement", placementRec); e != nil {
			a.warn("placement decision record failed: %v", e)
		}
	}
	pane := ""
	tab := ""
	pool := ""
	var harnessSession HarnessSession
	briefMayHaveBeenSent := false
	var confirm briefConfirm
	// unstarted: the launch failed before a harness started in pane, so the
	// pane has no agent record and its cleanup closes the tab this attempt made.
	unstarted := false
	// agentStartCut: the launch cutoff interrupted the agent-start command
	// itself. A cutoff during its later readiness proof uses session-aware cleanup.
	agentStartCut := false
	// idleWaitTimedOut: herdr's own timeout ended the initial agent wait after
	// the session was confirmed, so the pane may show an unknown status.
	idleWaitTimedOut := false
	// harnessNotStarted: the pane's shell printed a launch failure and its prompt
	// is back, so no harness ran (harness_not_started.go). Its cleanup takes the
	// same proof as a killed agent start, with no cleanup_pending hold.
	harnessNotStarted := false
	// submitUnrecorded: job.brief_submitting could not be written, so nothing
	// was typed. The pane needs no session proof; it takes the killed agent
	// start's own-pane proof (hk 9780).
	submitUnrecorded := false
	// The row records the grant this attempt starts under, so its release
	// finds the row whatever grant the job holds by then (hk 5294).
	quotaEpoch, e := jobowner.Epoch(a.Jobs, s.Job)
	if e != nil {
		return fail(exitStateConflict, "job assignment unreadable: %v", e)
	}
	defer func() {
		if !committed {
			cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
			defer cancel()
			if pane != "" {
				capture := a.captureFailure(cleanup, s.Job, pane)
				var closeErr error
				switch {
				case confirm.StartupScreen != "":
					startupScreen := confirm.StartupScreen
					if confirm.KeepStartupPane {
						closeErr = fail(exitStateConflict, "Codex reported work or a session during submission")
					} else if capture != startupScreen {
						closeErr = fail(exitStateConflict, "Codex startup prompt changed before cleanup")
					} else {
						closeErr = a.closeFailedSpawnPane(cleanup, s, pane, seat.Kind, harnessSession, briefMayHaveBeenSent, false, startupScreen)
					}
					if closeErr != nil {
						a.recordCleanupRefused(cleanup, s, pane, seat.Kind, closeErr)
					} else if lateCodexPrompt(startupScreen) == "hooks_review" {
						err = fail(exitTrustPrompt, "HOOKS_REVIEW_REQUIRED: brief typed and not taken by Codex at its Hooks need review screen; pane closed")
					} else {
						err = fail(exitTrustPrompt, "WORKSPACE_TRUST_REQUIRED: brief typed and not taken by Codex at its directory trust prompt; pane closed")
					}
				case confirm.LoginScreen:
					if !loginscreen.Matches(seat.Kind, capture) {
						closeErr = fail(exitStateConflict, "login screen changed before cleanup")
						a.recordCleanupRefused(cleanup, s, pane, seat.Kind, closeErr)
					} else if closeErr = a.closeLoginScreenSpawn(cleanup, s, pane, seat.Kind, harnessSession); closeErr != nil {
						a.recordCleanupRefused(cleanup, s, pane, seat.Kind, closeErr)
					}
				case unstarted:
					closeErr = a.closeUnstartedSpawn(cleanup, s, tab, pane, seat.Kind)
				case agentStartCut, harnessNotStarted, submitUnrecorded:
					closeErr = a.closeKilledAgentStart(cleanup, s, tab, pane, seat.Kind)
				default:
					closeErr = a.closeFailedSpawn(cleanup, s, pane, seat.Kind, harnessSession, briefMayHaveBeenSent, idleWaitTimedOut || ErrorCode(err) == exitSubmitUnconfirmed)
				}
				if closeErr != nil {
					retrySafe = false
					keptPane = pane
					a.warn("pane cleanup failed; inspect with panewire find %s before retry: %v", s.Label, closeErr)
					err = keepPaneNotice(err, pane)
				}
			}
			if pool != "" && retrySafe {
				if _, e := a.ledger().ReleaseQuotaPoolEpoch(cleanup, s.Job, pool, quotaEpoch, nil); e != nil {
					retrySafe = false
					a.warn("quota cleanup failed: %v", e)
				}
			}
			if retrySafe && s.hubSuccessorEligible && SpawnRefusalCode(err.Error(), ErrorCode(err)) == "shell_start_fault" {
				reason := "launch_fault(shell_start_fault)"
				if e := a.MarkJobLostBecause(cleanup, s.Job, reason); e != nil {
					retrySafe = false
					a.jobRecordFailed(cleanup, s.Job, "launch_fault", e)
				} else {
					a.hubSpawnLost = true
					_ = RecordJobEnded(cleanup, a.Jobs, s.Job, pane, reason)
				}
			}
		}
	}()
	startedQuotaClaim := time.Now()
	rec, e := a.ledger().RecordQuotaPool(ctx, arbiter.QuotaRun{Job: s.Job, Profile: seat.gateName(), LaunchProfile: launchProfile(seat.Canon, launch.Effort), Gate: granted, Epoch: quotaEpoch})
	a.stage("claim", startedQuotaClaim)
	if e != nil {
		return ledgerFail(e, "lease")
	}
	pool = rec.Pool
	hadPool = true
	mockEnv, e := a.mock(ctx, s, seat)
	if e != nil {
		return e
	}
	argv, env, e := a.launchArgs(seat, launch)
	if e != nil {
		return e
	}
	argv = withSessionName(seat.Kind, argv, s.Job)
	if seat.Kind == "omp" {
		if overlay := ompLaunchOverlay(s.Role, s.Purpose); overlay != "" {
			configPath, err := writeOMPLaunchConfigOverlay(overlay)
			if err != nil {
				return fail(exitConfig, "omp launch config overlay: %v", err)
			}
			defer func() {
				if err := os.Remove(configPath); err != nil && !os.IsNotExist(err) {
					a.warn("omp launch config overlay cleanup failed: %v", err)
				}
			}()
			argv = append(argv, "--config", configPath)
		}
	}
	for _, v := range mockEnv {
		if path, ok := strings.CutPrefix(v, "PANEWIRE_MOCK_CONFIG="); ok {
			argv = append(argv, "--strict-mcp-config", "--mcp-config", path)
		}
	}
	env = append(env, mockEnv...)
	env = append(env, "ARBITER_JOB="+s.Job, "ARBITER_RESOURCE="+pool, "ARBITER_KIND=quota_pool", "ARBITER_PROFILE="+seat.gateName(), "HK_TASK_ID="+s.Task)
	// Bind the attempt: the job's grant epoch on this node at launch, which
	// the worker's producer calls present and nothing in the tree can change
	// (docs/producer-attempt-grant.md). A legacy-only id cannot hold a grant.
	if jobowner.ValidID(s.Job) {
		epoch, e := jobowner.Epoch(a.Jobs, s.Job)
		if e != nil {
			return fail(exitConfig, "job assignment unavailable: %v", e)
		}
		env = append(env, jobowner.EpochEnv+"="+strconv.FormatUint(epoch, 10))
	}
	// The pane's hub lane is its label (registered below). Naming it here lets
	// the pane's `panewire inbox` commands default to their own lane.
	env = append(env, "PANEWIRE_LANE="+s.Label)
	// Each session works in its own worktree directory, and without -trimpath
	// that directory is part of every package's action id: two worktrees of one
	// commit then share nothing (hk 5160). The spawner's own GOFLAGS is kept.
	if boolean(a.Config.Local, "go_trimpath", true) {
		env = append(env, "GOFLAGS="+goFlagsForPane(effectiveGOFLAGS()))
	}
	if seat.Kind == "claude" && s.Purpose != "director" {
		env = append(env, "CLAUDE_CODE_ENABLE_PROMPT_SUGGESTION=false")
	}
	// The shell's start-up must not hold the launch on a y/n question (hk 7307).
	env = append(env, shellStartEnv)
	// The trust grant resolves s.CWD by path and stays after a refusal: check
	// before it, so a directory already swapped gets no grant, and again after
	// it, since it resolved whatever was there then (hk 6431).
	checkLaunchDir := func() error {
		e := s.launchDir.verify(s.CWD)
		if e != nil {
			a.stage("launch", time.Now())
		}
		return e
	}
	if e = checkLaunchDir(); e != nil {
		return e
	}
	if e = a.workspaceTrust(ctx, s, seat, env); e != nil {
		return fail(exitConfig, "workspace trust: %v", e)
	}
	if e = checkLaunchDir(); e != nil {
		return e
	}
	// The launch may not spend the brief's submit window (hk 5174): it ends
	// where the window begins, or the spawn refuses before any pane exists.
	launchCtx, endLaunch, e := a.reserveSubmitWindow(ctx)
	if e != nil {
		return e
	}
	defer endLaunch()
	startedLaunch := time.Now()
	launchRecorded := false
	defer func() {
		if !launchRecorded {
			a.stage("launch", startedLaunch)
		}
	}()
	createTab := func(workspace string) (Result, error) {
		// herdr resolves --cwd by path, so each create checks right before it
		// that the path still names the bound directory (hk 6431).
		if e := s.launchDir.verify(s.CWD); e != nil {
			return Result{}, e
		}
		s.placement.started = true
		args := []string{"tab", "create", "--workspace", workspace, "--cwd", s.CWD, "--label", s.Label, "--no-focus"}
		for _, v := range env {
			args = append(args, "--env", v)
		}
		// Under the node's context, not the launch's: a create the launch
		// deadline killed may have committed, and its pane_id would never be
		// parsed. A create that returns late is cleaned up with its pane, and
		// start refuses on the expired launch context.
		return a.call(ctx, "herdr", args...), nil
	}
	// A create the node cannot account for (it timed out, or answered with
	// something unusable) may have made a tab: keep the claim and record cleanup
	// pending instead of calling the spawn safe to retry.
	createOutcomeUnknown := func(r Result) {
		if ctx.Err() != nil || r.Code == 0 {
			retrySafe = false
		}
	}
	if e = a.launchCutoff(launchCtx, ctx, "before tab create"); e != nil {
		return e
	}
	r, e := createTab(s.Workspace)
	if e != nil {
		return e
	}
	if e = check(r, "herdr tab create"); e != nil {
		createOutcomeUnknown(Result{Code: 1})
		// Another spawn's failed cleanup may close a workspace this spawn
		// adopted before the tab exists. A label can be recreated; an id cannot.
		if !workspaceGone(r) || herdrWorkspaceID.MatchString(configuredWorkspace) {
			return e
		}
		retryWorkspace, retryCreated, retryErr := a.resolveWorkspace(ctx, configuredWorkspace)
		if retryErr != nil {
			return retryErr
		}
		if retryCreated != nil {
			createdWorkspaces = append(createdWorkspaces, retryCreated)
		}
		s.Workspace = retryWorkspace
		if e = a.launchCutoff(launchCtx, ctx, "before the second tab create"); e != nil {
			return e
		}
		if r, e = createTab(s.Workspace); e != nil {
			return e
		}
		if e = check(r, "herdr tab create"); e != nil {
			createOutcomeUnknown(Result{Code: 1})
			return e
		}
	}
	var created map[string]any
	if e = json.Unmarshal([]byte(r.Out), &created); e != nil {
		retrySafe = false
		return e
	}
	created = unwrap(created)
	root, _ := created["root_pane"].(map[string]any)
	pane = str(root, "pane_id")
	s.placement.execution.PaneID = pane
	s.placement.execution.Kind = seat.Kind
	tab = createdTabID(created)
	if pane == "" {
		retrySafe = false
		return fail(exitConfig, "tab create omitted pane_id")
	}
	// The first local record of the pane this spawn opened, written before
	// anything runs in it (hk 9755): a node restarted before job.spawned can
	// then prove which pane was this spawn's own. When the record cannot be
	// written the spawn stops here and closes the tab it created, as the
	// launch cutoff after tab create does.
	if e = a.recordPaneOpened(ctx, s, seat, pane, tab); e != nil {
		closeCtx, closeCancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
		defer closeCancel()
		if closeErr := a.closeCreatedWorkspace(closeCtx, &createdWorkspace{workspace: s.Workspace, tab: tab, rootPane: pane}); closeErr == nil {
			pane = ""
		} else {
			a.warn("tab %s left open after the pane record failed: %v", tab, closeErr)
		}
		return e
	}
	// The create came back after the launch cutoff: no harness is started, so
	// the failed-agent cleanup (which needs an agent identity) cannot close this
	// shell. Close the exact tab this attempt created, and forget the pane once
	// it is gone; a close that fails leaves the pane for cleanup_pending.
	if e = a.launchCutoff(launchCtx, ctx, "after tab create"); e != nil {
		closeCtx, closeCancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
		defer closeCancel()
		if closeErr := a.closeCreatedWorkspace(closeCtx, &createdWorkspace{workspace: s.Workspace, tab: tab, rootPane: pane}); closeErr == nil {
			pane = ""
		} else {
			a.warn("tab %s left open after the launch cutoff: %v", tab, closeErr)
		}
		return e
	}
	if e = a.start(launchCtx, s, seat, launch, pane, argv, func() {
		harnessSession = a.harnessSession(ctx, pane, seat.Kind)
	}); e != nil {
		_, unstarted = e.(unstartedError)
		var cut agentStartCutError
		agentStartCut = errors.As(e, &cut)
		var notStarted *harnessNotStartedError
		harnessNotStarted = errors.As(e, &notStarted)
		// Herdr can start Codex and return its own readiness timeout before
		// the launch context expires. Let cleanup prove the created pane.
		if seat.Kind == "codex" && strings.Contains(e.Error(), "timed out waiting for agent startup") {
			harnessSession = FindHarnessSession(nil, pane, seat.Kind)
		}
		return a.launchBudgetSpent(launchCtx, ctx, e)
	}
	idleTimeout := landingIdleTimeout(seat.Kind, time.Duration(integer(a.Config.Local, "shell_ready_timeout_ms", 120000))*time.Millisecond)
	idleDeadline := a.Now().Add(idleTimeout)
	if e = a.waitAgentIdle(launchCtx, pane, idleTimeout); e != nil {
		var timedOut agentWaitTimeoutError
		idleWaitTimedOut = errors.As(e, &timedOut)
		if trustErr := a.checkTrustPrompt(launchCtx, seat.Kind, pane, s.CWD); trustErr != nil {
			e = trustErr
			idleWaitTimedOut = false
		}
		return a.launchBudgetSpent(launchCtx, ctx, e)
	}
	a.stage("launch", startedLaunch)
	launchRecorded = true
	// Brief submit (hk 5585): the pointer is written, typed into the pane and
	// recorded. It ends before the landing proof, so the trace separates the two.
	startedSubmit := time.Now()
	submitRecorded := false
	defer func() {
		if !submitRecorded {
			a.stage(StageBriefSubmit, startedSubmit)
		}
	}()
	pointer, e := a.writeDeliveredBrief(s.Job, payload)
	if e != nil {
		return e
	}
	var initialScreen string
	markPossiblySent := func() { briefMayHaveBeenSent = true }
	// job.brief_submitting is written right before the first call that can
	// type the brief (hk 9755): a node cut off after it may have the brief
	// running, so the restart settle never closes the pane. If the write
	// fails nothing is typed and the spawn takes its failure path, closing the
	// pane by the own-pane proof. For Codex the composer proof runs first, so
	// its write follows that proof.
	if seat.Kind == "codex" {
		initialScreen, e = a.codexInitialScreen(launchCtx, s, launch, pane, idleDeadline, &harnessSession)
		if e != nil {
			return a.launchBudgetSpent(launchCtx, ctx, e)
		}
		if e = a.recordBriefSubmitting(ctx, s, seat, pane, tab); e != nil {
			submitUnrecorded = true
			return e
		}
		e = a.submitInitialBrief(ctx, seat.Kind, pane, pointer, markPossiblySent)
	} else {
		if e = a.recordBriefSubmitting(ctx, s, seat, pane, tab); e != nil {
			submitUnrecorded = true
			return e
		}
		initialScreen, e = a.sendBriefTracking(ctx, seat.Kind, pane, pointer, markPossiblySent)
	}
	if e != nil {
		return e
	}
	// The brief is in the pane. Record that before waiting on the submit
	// window, so a pane that runs after a 76 can still complete (hk 5174).
	if e = a.recordBriefSent(ctx, s, seat, launch, pane, tab, pool, owner, payload); e != nil {
		return e
	}
	a.stage(StageBriefSubmit, startedSubmit)
	submitRecorded = true
	startedLanding := time.Now()
	landingRecorded := false
	defer func() {
		if !landingRecorded {
			a.stage("landing", startedLanding)
		}
	}()
	confirm, e = a.confirmBrief(ctx, seat.Kind, pane, pointer, initialScreen)
	if e != nil {
		return e
	}
	if seat.Kind == "omp" || seat.Kind == "cmd" {
		if e = a.modelProof(ctx, seat, launch, s.CWD, pane, pointer); e != nil {
			return e
		}
	}
	if e = a.taskLink(ctx, s, task, bypassed); e != nil {
		var claimFailure *taskClaimFailure
		if !errors.As(e, &claimFailure) {
			return e
		}
		a.warn("job %s task %s: %s; link the task manually", s.Job, s.Task, claimFailure.reason)
		id := sha256.Sum256([]byte(s.Job))
		text := fmt.Sprintf("[panewire] TASK_LINK_FAILED job=%s task=%s reason=%s; link the task manually", s.Job, s.Task, claimFailure.reason)
		r := a.call(ctx, "panewire", "emit", "--kind", "lane.event", "--lane", owner, "--type", "automation-failed", "--event-id", fmt.Sprintf("task-link-failed-%x", id[:]), "--text", text, "--inbox-root", filepath.Dir(a.Jobs))
		if r.Code != 0 {
			a.warn("task link notice failed (exit %d)", r.Code)
		}
	}
	a.stage("landing", startedLanding)
	landingRecorded = true
	a.spawnedJobRecord(ctx, s, seat, launch, pane, pool, owner)
	lane := s.Label
	parent := owner
	machine := a.machine()
	laneOK := false
	// A --parent-job takeover registers after this spawn commits: it moves the
	// predecessor's lane row, and a spawn that fails must leave that row where
	// it is. Every other spawn registers under its own label here.
	if !s.replacesParent() {
		if registration, e := a.registerLaneWithRetry(ctx, lanePutRequest{Lane: lane, Machine: machine, Pane: pane, Job: s.Job, Parent: parent, Role: s.Role}); e != nil {
			s.laneUnregistered = true
			s.laneError = laneFailureReason(e)
		} else {
			lane, laneOK = registration.Lane, true
			s.registeredLane = &Job{HubLane: lane, Machine: machine, Pane: pane, Role: s.Role}
		}
	}
	receipt := a.spawnReceipt(ctx, s, seat, launch, pane, tab, pool, owner, machine)
	if laneOK {
		receipt["hub_lane"] = lane
		receipt["hub_lane_machine"] = machine
	}
	if s.laneUnregistered {
		receipt["lane_unregistered"] = true
		if s.laneError != "" {
			receipt["lane_error"] = s.laneError
		}
	}
	// The hub request this execution answers, so a restart settle can tell
	// this attempt's record from another launch's under the same job name
	// (hk 5829).
	if id := spawnNodeRequestID(ctx); id != "" {
		receipt["node_request_id"] = id
	}
	// The brief that appeared in the composer after the landing proof, and the
	// one Return that submitted it (hk 6483), so the case can be counted.
	if confirm.LateComposer {
		receipt["brief_late_composer"] = true
	}
	if confirm.LateReturn {
		receipt["brief_late_return"] = true
	}
	if e = a.event(ctx, s.Job, "job.spawned", receipt); e != nil {
		return e
	}
	committed = true
	notifySpawnLanded(ctx)
	if s.replacesParent() {
		hint := takeoverLaneName(s, task)
		a.finishTaskTakeover(ctx, &s, task, owner, hint, pane, machine)
		lane = hint
		if s.registeredLane != nil {
			lane, laneOK = s.registeredLane.HubLane, true
		}
	}
	s.placement.placed = true
	if rerr := a.recordLadderStep(ctx, s, launch, seat); rerr != nil {
		a.warn("ladder step not recorded: %v", rerr)
	}
	s.placement.execution.Repo = a.placementRepo(ctx, s.CWD)
	if e = a.startWatch(s.Job); e != nil {
		a.warn("completion watcher failed: %v", e)
	}
	// A spawn the hub's node executes, in a daemon that runs the node's lane
	// reconcile loop, leaves the notice to that pass: it registers the lane
	// again every few minutes, and a lane it registers needs no notice. Any
	// other spawn announces at once.
	if s.laneUnregistered && (spawnNodeRequestID(ctx) == "" || !nodeLaneReconcileRuns(ctx)) {
		a.announceLaneUnregistered(ctx, s, lane, parent, pane, machine)
	}
	laneStatus := ""
	if laneOK {
		laneStatus = " lane=" + lane + "@" + machine
	} else if s.laneUnregistered {
		laneStatus = " lane=UNREGISTERED"
	}
	briefStatus := ""
	if confirm.LateComposer {
		briefStatus = " brief=late_composer"
	}
	fmt.Fprintf(a.Out, "OK pane=%s session=%s model=%s label=%s status=working landed=yes job=%s quota_record=%s/quota_pool%s placement=%s%s\n", pane, a.herdrSession(), s.Profile, s.Label, s.Job, pool, laneStatus, s.placement.execution.receipt(), briefStatus)
	a.finishPlacement(ctx, s, nil)
	if s.laneUnregistered && a.envOr("PANEWIRE_LANE_STRICT", "WRK_LANE_STRICT") == "1" {
		return fail(exitLaneUnregistered, "%s pane exists but lane is UNREGISTERED", s.Role)
	}
	unlockOperation()
	return nil
}

// gateRequestedBy is the requested-by a spawn's gate requests may carry: the
// operator request's requester, only beside the operator request itself. A
// bare --requested-by names the lane a failed spawn notifies and never
// reaches the gate (hk 3080).
func gateRequestedBy(s Spawn) string {
	if s.OperatorRequest == "" {
		return ""
	}
	return s.RequestedBy
}

// spawnQuotaRequest is the catalog and gate request for a spawn's seat and rung.
func (a *App) spawnQuotaRequest(s Spawn, seat Seat, effort string) QuotaRequest {
	return QuotaRequest{Profile: seat.Canon, GateProfile: seat.gateName(), Effort: effort, Role: s.Role, OperatorRequest: s.OperatorRequest, RequestedBy: gateRequestedBy(s), Purpose: s.Purpose, AccountKey: s.AccountKey, E6Arm: a.e6Arm(s.E6Arm, s.e6ArmLocked), E6ArmLocked: s.e6ArmLocked}
}

// checkLaunchRow is the launch-row half of admitLaunch: the catalog row the
// request resolves to, then the seat's own rules (grade cover, E6 marker). A
// dry run runs it too, so the preview refuses what a real spawn refuses. It
// takes no gate receipt, lease or reservation.
func (a *App) checkLaunchRow(ctx context.Context, s Spawn, seat Seat, qr QuotaRequest, effort, selEffort, grade, authorFamily string, autoSel bool, hostName string, hostCfg map[string]any) (Launch, error) {
	launch, e := a.Quota.Launch(ctx, qr)
	if e != nil {
		// Preserve the gate's role/quota refusal even when the catalog also
		// refuses this launch; no fallback launch data is ever invented.
		if _, gateErr := a.Quota.Gate(ctx, qr); gateErr != nil {
			return Launch{}, gateErr
		}
		return Launch{}, e
	}
	if effort != "" && launch.Effort != effort {
		return Launch{}, fail(exitConfig, "catalog effort does not match request")
	}
	if autoSel && selEffort != "" && launch.Effort != selEffort {
		return Launch{}, fail(exitConfig, "launch rung does not match selected catalog rung")
	}
	if launch.Profile != seat.Canon {
		return Launch{}, fail(exitConfig, "catalog profile mismatch")
	}
	if topRoutingRole(s.RoutingRole) {
		grade = ""
		if !(&routing{role: s.RoutingRole}).admitsSeat(seat, launch.ModelID) {
			return Launch{}, fail(exitSeatRefused, "NO_ROLE_CANDIDATE: model %s in harness %s cannot consult", launch.ModelID, seat.Kind)
		}
	}
	if e = seat.check(launch, s.Role, grade, authorFamily, a.e6Arm(s.E6Arm, s.e6ArmLocked), capability(a.readinessStates(ctx), hostName, hostCfg, seat.Capability), s.route.sameFamilyOK()); e != nil {
		return Launch{}, e
	}
	return launch, nil
}

// checkSpawnAdmission covers the catalog row, seat rules and escalation gate
// shared by a dry-run and a real spawn. It does not read quota or claim a seat.
func (a *App) checkSpawnAdmission(ctx context.Context, s Spawn, seat Seat, qr QuotaRequest, effort, selEffort, grade, authorFamily string, autoSel bool, hostName string, hostCfg map[string]any) (Launch, error) {
	launch, err := a.checkLaunchRow(ctx, s, seat, qr, effort, selEffort, grade, authorFamily, autoSel, hostName, hostCfg)
	if err != nil {
		return Launch{}, err
	}
	familyGate := s.route.familyAdmitsGate(launch.row())
	if seat.closesGate(launch.Gate) && !s.AllowEscalation && !familyGate {
		return Launch{}, fail(exitSeatRefused, "%s is a %s rung; pass --allow-escalation", seat.Canon, launch.Gate)
	}
	return launch, nil
}

func (a *App) checkDryRunAdmission(ctx context.Context, s Spawn, hostName string, hostCfg map[string]any) error {
	seat, ok := a.Policy.Profiles[s.Profile]
	if !ok {
		return fail(exitConfig, "missing seat policy for %s", s.Profile)
	}
	effort := firstNonempty(s.Effort, seat.Effort)
	_, err := a.checkSpawnAdmission(ctx, s, seat, a.spawnQuotaRequest(s, seat, effort), effort, effort, s.TaskGrade, s.ParentFamily, false, hostName, hostCfg)
	return err
}

// admitLaunch resolves the launch rung for a selected seat and asks the quota
// gate and the hub for the spawn; it claims and writes nothing.
func (a *App) admitLaunch(ctx context.Context, s Spawn, seat Seat, effort, selEffort, grade, authorFamily string, autoSel bool) (Launch, string, error) {
	qr := a.spawnQuotaRequest(s, seat, effort)
	launch, e := a.checkSpawnAdmission(ctx, s, seat, qr, effort, selEffort, grade, authorFamily, autoSel, a.machine(), a.Config.Local)
	if e != nil {
		return Launch{}, "", e
	}
	qr.Effort = launch.Effort
	accountPool, _, _ := strings.Cut(s.AccountKey, ":")
	pool, err := boundPool(launch.Pool, accountPool)
	if err != nil {
		return Launch{}, "", err
	}
	policy, err := a.poolPolicy()
	if err != nil {
		return Launch{}, "", err
	}
	if s.AccountKey != "" {
		key, acc := a.remoteAccount(ctx, pool, a.machine(), a.Config.Local, s.AccountKey)
		if why := selectedAccountReason(s.AccountKey, key, acc, policy.isCredit(pool)); why != "" {
			return Launch{}, "", fail(exitAuthUnavailable, "AUTH_UNAVAILABLE: executing host %s cannot confirm the selected account %s: %s", a.machine(), s.AccountKey, why)
		}
	}
	if policy.isCredit(pool) {
		if err := a.creditPoolStatus(ctx, pool); err != nil {
			return Launch{}, "", err
		}
	}
	gate, e := a.Quota.Gate(ctx, qr)
	if e != nil {
		return Launch{}, "", e
	}
	granted, err := admissionGate(seat.gateName(), s.AccountKey, pool, gate)
	if err != nil {
		return Launch{}, "", err
	}
	if pool == "" && policy.isCredit(granted.Pool) {
		if err := a.creditPoolStatus(ctx, granted.Pool); err != nil {
			return Launch{}, "", err
		}
	}
	launch.Pool = granted.Pool
	if e = a.hubGate(ctx, s.CWD, launch.Pool); e != nil {
		return Launch{}, "", e
	}
	return launch, gate, nil
}
func (a *App) attachSelection(rec map[string]any, s Spawn) {
	if s.ConsultStamp != nil {
		// A planned consult's seat was pinned by the planner, so selection never
		// ran here; its carried stamp is the consult half of the record selection
		// would have written (hk 4875).
		if s.Sel == nil {
			s.Sel = map[string]any{}
		}
		if _, ok := s.Sel["consult"]; !ok {
			s.Sel["consult"] = consultStampRecord(s.ConsultStamp)
		}
	}
	state := a.fleetStateRecord()
	if s.Sel != nil {
		if state != nil {
			s.Sel["state"] = state
		}
		rec["selection"] = s.Sel
	}
	if state != nil {
		rec["state"] = state
	}
	if s.Containment != "" {
		rec["containment"] = s.Containment
	}
	if s.OverrideReason != "" {
		rec["override_reason"] = s.OverrideReason
	}
}
func firstNonempty(values ...string) string { return cmp.Or(values...) }
func unwrap(m map[string]any) map[string]any {
	if r, ok := m["result"].(map[string]any); ok {
		return r
	}
	return m
}
func (a *App) machine() string {
	if mapping, ok := a.Config.Hub["session_machine_ids"].(map[string]any); ok {
		session := a.herdrSession()
		if id := str(mapping, session); id != "" {
			return id
		}
	}
	for _, m := range []map[string]any{a.Config.Local, a.Config.Hub} {
		if v := str(m, "machine_id"); v != "" {
			return v
		}
	}
	return "local"
}
func (a *App) captureFailure(ctx context.Context, job, pane string) string {
	r := a.call(ctx, "herdr", "pane", "read", pane, "--source", "visible", "--lines", "80")
	if r.Code != 0 {
		return ""
	}
	dir := filepath.Join(a.Jobs, job)
	if os.MkdirAll(dir, 0700) != nil {
		return r.Out
	}
	f, e := os.CreateTemp(dir, "spawn-failure-*.txt")
	if e == nil {
		_, _ = f.WriteString(r.Out)
		_ = f.Close()
	}
	return r.Out
}
func safeReport(root, job, parent, path string) error {
	if !filepath.IsAbs(path) {
		return fail(exitUsage, "report must be absolute")
	}
	for _, id := range []string{job, parent} {
		if id != "" && within(filepath.Join(root, id), path) {
			return noSymlinks(path)
		}
	}
	return fail(exitUsage, "report must be under the job or parent job directory")
}

// ReportAllowed is the report rule Spawn applies to a --report path, exported
// so the hub can test a successor's report against the node's check (hk 8449).
func ReportAllowed(jobs, job, parent, path string) error {
	return safeReport(jobs, job, parent, path)
}

func within(root, path string) bool {
	rel, e := filepath.Rel(root, path)
	return e == nil && rel != "." && rel != ".." && !strings.HasPrefix(rel, ".."+string(os.PathSeparator))
}

// noSymlinks refuses a path that crosses a symlink. A symlink directly under
// the root is the OS layout, not a link a job or an operator planted: macOS
// maps /var, /tmp and /etc to /private/..., so every temp dir sits behind
// /var (hk 5282). Only root can create one, so it is allowed; any deeper
// symlink is refused.
func noSymlinks(path string) error {
	for p := filepath.Clean(path); p != filepath.Dir(p); p = filepath.Dir(p) {
		s, e := os.Lstat(p)
		if os.IsNotExist(e) {
			continue
		}
		if e != nil {
			return e
		}
		if s.Mode()&os.ModeSymlink != 0 && filepath.Dir(p) != string(filepath.Separator) {
			return fail(exitUsage, "symlink path refused: %s", p)
		}
	}
	return nil
}

// writeDeliveredBrief stores the full brief in the job dir on this host and
// returns the one-line pointer that is typed into the pane instead. Typing the
// whole brief lost everything past about 1 KB on a remote host, and the pane
// still reported a landed brief; a file has no such limit.
// spawnReceipt is the job.spawned receipt of a pane the node launched, without
// the lane fields registration adds. job.brief_sent carries the same fields, so
// a `done` that adopts it (adoptBriefSent) leaves the job as a spawn would.
func (a *App) spawnReceipt(ctx context.Context, s Spawn, seat Seat, launch Launch, pane, tab, pool, owner, machine string) map[string]any {
	receipt := map[string]any{"pane_id": pane, "tab_id": tab, "herdr_session": a.herdrSession(), "label": s.Label, "profile": s.Profile, "launch_profile": launchProfile(seat.Canon, launch.Effort), "model_id": launch.ModelID, "effort": launch.Effort, "family": seat.Family, "role": s.Role, "lane_role": s.Role, "owner_lane": owner, "parent_lane": s.Parent, "task_id": s.Task, "report": s.Report, "cwd": s.CWD, "keep": s.Keep, "pool": pool, "host": machine}
	// The grant epoch this attempt runs under, so a close can tell a receipt
	// from an earlier grant of the job to this node from the current one
	// (node_pane_close_ladder_fence.go). Absent when the grant is unreadable.
	if jobowner.ValidID(s.Job) {
		if epoch, e := jobowner.Epoch(a.Jobs, s.Job); e == nil {
			receipt["epoch"] = strconv.FormatUint(epoch, 10)
		}
	}
	// The request's time limit, so the node's pane sweep can end a reviewer or
	// consult by its real limit (hk 4747).
	receipt["expires_at"] = a.spawnExpiresAt(s).UTC().Format(time.RFC3339)
	receipt["harness_session"] = a.harnessSession(ctx, pane, seat.Kind)
	// Always a list: a receipt without one is an older release's, which the
	// long-run notice does not judge (long_run_notice.go).
	receipt["tags"] = requestTags(s)
	// What the node put on disk for a checkout spec: "sparse" carries the
	// paths the request left out, so the reviewer prompt may say they are
	// absent on purpose (hk 5098). Absent for a spawn with no spec.
	if s.checkoutMode != "" {
		receipt["checkout_mode"] = s.checkoutMode
	}
	if s.AccountKey != "" {
		receipt["account_key"] = s.AccountKey
	}
	if s.E6Arm != "" {
		receipt["e6_arm"] = s.E6Arm
	}
	return receipt
}

// requestTags is the tags the request named, sorted, empty and not nil when it
// named none.
func requestTags(s Spawn) []string {
	tags, _ := parseTags(cmp.Or(s.Tags, s.delegatedTags))
	slices.Sort(tags)
	return append([]string{}, tags...)
}

func (a *App) writeDeliveredBrief(job, payload string) (string, error) {
	dir := filepath.Join(a.Jobs, job)
	if e := os.MkdirAll(dir, 0700); e != nil {
		return "", e
	}
	path := filepath.Join(dir, "brief-delivered.md")
	if e := durable.ReplaceFileAtomically(path, ".brief-delivered-*", []byte(payload), 0600); e != nil {
		return "", e
	}
	sum := sha256.Sum256([]byte(payload))
	return fmt.Sprintf("Your brief is the file %s (%d bytes, sha256 %x). Read the whole file now, then follow it exactly; it is your only instruction.", path, len(payload), sum[:6]), nil
}
