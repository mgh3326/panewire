package fleet

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"math"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"time"
	"unicode"

	"github.com/mgh3326/panewire/internal/configkeys"
)

// Long runs with nothing pushed (docs/pane-sweep.md, "Long runs with nothing
// pushed", decision 682). A worker that stops loses what it has not pushed,
// and nothing else looks at a busy one. This step of the node's own pass tells
// the job's owner lane once about an implementer that has run past its bound
// with no end record and nothing pushed. It stops nothing, types into no pane
// and ends nothing.

// LongRunToldKind is the ledger record of one long-run notice.
const LongRunToldKind = "job.long_run_told"

// NodeNoteKind reports that a ledger kind is the node's own note about a job:
// never activity, an end or a revival. Every reader that takes an unknown or
// newest event for a sign of life skips it.
func NodeNoteKind(kind string) bool {
	return kind == StalePaneToldKind || kind == LongRunToldKind
}

const (
	longRunBound      = 2 * time.Hour
	longRunBlenderTag = "blender"
	longRunBlender    = 4 * time.Hour
	// longRunRetry spaces the tries of a job's notice that did not get
	// recorded, and longRunWarnEvery the warnings about a job whose checkout
	// or remote cannot be read.
	longRunRetry     = time.Hour
	longRunWarnEvery = time.Hour
	// longRunGitTimeout bounds one git command, the remote read among them.
	longRunGitTimeout   = 30 * time.Second
	longRunSubjectBytes = 120
)

// longRunSetting is spawn.json's long_run_notice over the defaults.
type longRunSetting struct {
	off   bool
	bound time.Duration
	tags  map[string]time.Duration
}

func defaultLongRunSetting() longRunSetting {
	return longRunSetting{bound: longRunBound, tags: map[string]time.Duration{longRunBlenderTag: longRunBlender}}
}

// boundFor is the longest bound that matches a job of these tags.
func (c longRunSetting) boundFor(tags []string) time.Duration {
	bound := c.bound
	for _, tag := range tags {
		bound = max(bound, c.tags[tag])
	}
	return bound
}

// parseLongRunSetting reads long_run_notice. No value is the defaults.
// bound_minutes and tag_bound_minutes replace their default, each as a whole.
// Any invalid value is an error, and the defaults then apply to all of it.
func parseLongRunSetting(raw json.RawMessage) (longRunSetting, error) {
	setting := defaultLongRunSetting()
	if len(raw) == 0 {
		return setting, nil
	}
	var doc struct {
		Off             bool             `json:"off"`
		BoundMinutes    *int64           `json:"bound_minutes"`
		TagBoundMinutes map[string]int64 `json:"tag_bound_minutes"`
	}
	if err := json.Unmarshal(raw, &doc); err != nil {
		return setting, err
	}
	unknown, err := configkeys.JSON(raw, &doc)
	if err != nil {
		return setting, err
	}
	configkeys.Warn(nil, "spawn.json long_run_notice", unknown)
	minutes := func(key string, n int64) (time.Duration, error) {
		if n < 1 || n > int64(math.MaxInt64/time.Minute) {
			return 0, fmt.Errorf("%s must be a positive number of minutes", key)
		}
		return time.Duration(n) * time.Minute, nil
	}
	setting.off = doc.Off
	if doc.BoundMinutes != nil {
		if setting.bound, err = minutes("bound_minutes", *doc.BoundMinutes); err != nil {
			return defaultLongRunSetting(), err
		}
	}
	if doc.TagBoundMinutes != nil {
		setting.tags = map[string]time.Duration{}
		for tag, n := range doc.TagBoundMinutes {
			if !tagPattern.MatchString(tag) {
				return defaultLongRunSetting(), fmt.Errorf("tag_bound_minutes names an invalid tag %q", tag)
			}
			if setting.tags[tag], err = minutes("tag_bound_minutes."+tag, n); err != nil {
				return defaultLongRunSetting(), err
			}
		}
	}
	return setting, nil
}

// longRun is one job that has run past its bound with no end record.
type longRun struct {
	job   Job
	cwd   string
	start time.Time
}

// TellLongRuns tells the owner lane of each implementer of this host that has
// run past its bound with nothing pushed since it started, once per job. The
// node runs it after its own local pass and never after a hub-ordered one.
// setting is spawn.json's long_run_notice as read for this pass. It uses only
// its own state on the sweeper, so the node runs it outside the sweep lock:
// a slow remote then holds up no hub command.
func (s *TaskPaneSweeper) TellLongRuns(ctx context.Context, a *App, setting json.RawMessage) {
	cfg, err := parseLongRunSetting(setting)
	switch {
	case err == nil:
		s.longRunBadSetting = ""
	case s.longRunBadSetting != string(setting):
		s.longRunBadSetting = string(setting)
		a.warn("spawn.json long_run_notice is invalid, the defaults apply: %v", err)
	}
	if cfg.off {
		return
	}
	entries, err := os.ReadDir(a.Jobs)
	if errors.Is(err, fs.ErrNotExist) {
		return
	}
	if err != nil {
		a.warn("long runs not judged: jobs directory unreadable: %v", err)
		return
	}
	for _, entry := range entries {
		// A stopping node reads nothing more and warns of nothing.
		if ctx.Err() != nil {
			return
		}
		id := entry.Name()
		if !entry.IsDir() || !validID(id) {
			continue
		}
		run, due := longRunDue(a, id, cfg)
		if !due {
			continue
		}
		now := a.Now()
		if tried, ok := s.longRunTried[id]; ok && now.Sub(tried) < longRunRetry {
			continue
		}
		work, err := a.longRunWork(ctx, run.cwd, run.start)
		if err != nil {
			if warned, ok := s.longRunWarned[id]; !ok || now.Sub(warned) >= longRunWarnEvery {
				if s.longRunWarned == nil {
					s.longRunWarned = map[string]time.Time{}
				}
				s.longRunWarned[id] = now
				a.warn("long run of job %s not judged: %v", id, err)
			}
			continue
		}
		if work.pushed {
			continue
		}
		// The git reads take a while: the job may have ended or asked since.
		if run, due = longRunDue(a, id, cfg); due {
			s.tellLongRun(ctx, a, run, work)
		}
	}
}

// longRunQuotaStop reports a job.lost that only announces a quota stop the job
// may come back from. Such a record is not the job reporting.
func longRunQuotaStop(ev Event) bool {
	return ev.Kind == "job.lost" && str(ev.Payload, "reason") == "quota_stop" && !payloadBool(ev.Payload, "final")
}

// longRunDue judges a job by its records alone: everything but whether it has
// pushed. A job whose ledger cannot be read is not due.
func longRunDue(a *App, id string, cfg longRunSetting) (longRun, bool) {
	events, err := a.events(id)
	if err != nil {
		return longRun{}, false
	}
	// The fold's one error is a ledger with no claim, receipt or task, which
	// has no spawn record either.
	j, err := foldJob(id, events)
	if err != nil || j.Reaped {
		return longRun{}, false
	}
	ordered := sequenceGroups(events)
	claim := 0
	for i, ev := range ordered {
		switch ev.Kind {
		case "job.claim", "job.claimed", "job.reclaim":
			claim = i
		case "job.completed", "job.escalate", LongRunToldKind:
			return longRun{}, false
		case "job.lost":
			if !longRunQuotaStop(ev) {
				return longRun{}, false
			}
		}
	}
	now := a.Now()
	var spawned *Event
	var back time.Time
	for _, ev := range ordered[claim:] {
		var at time.Time
		switch {
		case ev.Kind == "job.spawned":
			spawned, at = &ev, ev.when
		case ev.Kind == "job.reprompted" && str(ev.Payload, "reason") == QuotaStopResumeReason:
			at = ev.when
		case longRunQuotaStop(ev):
			// A reset still ahead starts nothing yet.
			if reset, err := time.Parse(time.RFC3339, str(ev.Payload, "reset_at")); err == nil && !reset.After(now) {
				at = reset
			}
		}
		if at.After(back) {
			back = at
		}
	}
	if spawned == nil || str(spawned.Payload, "role") != "implementer" {
		return longRun{}, false
	}
	// A receipt with no tags list is an older release's.
	raw, ok := spawned.Payload["tags"].([]any)
	if !ok {
		return longRun{}, false
	}
	var tags []string
	for _, tag := range raw {
		if name, ok := tag.(string); ok {
			tags = append(tags, name)
		}
	}
	if now.Sub(back) < cfg.boundFor(tags) {
		return longRun{}, false
	}
	if stop, stopped := announcedQuotaStop(j); stopped && stop.Reset.After(now) {
		return longRun{}, false
	}
	if !paneSweepNoOpenQuestion(a, j, now) {
		return longRun{}, false
	}
	return longRun{job: j, cwd: str(spawned.Payload, "cwd"), start: back}, true
}

// longRunWork is what a job's checkout holds against its remote.
type longRunWork struct {
	// pushed reports a push since the start; the rest is then not read.
	pushed bool
	// noBranch says why the checkout has no branch of its own, "" when it has.
	noBranch          string
	changed, unpushed int
	commit, subject   string
	committed         time.Time
}

// longRunGit runs one git read in cwd. It takes no optional lock, so it never
// stands in the way of the worker's own git, and never waits for a password.
func (a *App) longRunGit(ctx context.Context, cwd string, env []string, args ...string) (string, error) {
	r := a.callCommand(ctx, "git", Command{
		Name:    a.commandName("git"),
		Args:    append([]string{"-C", cwd}, args...),
		Env:     append([]string{"GIT_TERMINAL_PROMPT=0", "GIT_OPTIONAL_LOCKS=0"}, env...),
		Timeout: longRunGitTimeout,
	})
	if r.Code != 0 {
		// Never git's own words: they can carry a remote URL.
		return "", fmt.Errorf("git %s exited %d", args[0], r.Code)
	}
	return r.Out, nil
}

// longRunWork reads the checkout. An error is a read that says nothing: the
// directory is gone, is no git work tree, or its remote cannot be read.
func (a *App) longRunWork(ctx context.Context, cwd string, start time.Time) (longRunWork, error) {
	var work longRunWork
	// git -C "" would read the node's own directory.
	if !filepath.IsAbs(cwd) {
		return work, errors.New("no cwd recorded")
	}
	if _, err := os.Stat(cwd); err != nil {
		return work, fmt.Errorf("cwd unreadable: %w", err)
	}
	inside, err := a.longRunGit(ctx, cwd, nil, "rev-parse", "--is-inside-work-tree")
	if err != nil || strings.TrimSpace(inside) != "true" {
		return work, errors.New("cwd is no git work tree")
	}
	branch, err := a.longRunGit(ctx, cwd, nil, "branch", "--show-current")
	if err != nil {
		return work, err
	}
	branch = strings.TrimSpace(branch)
	query := []string{"ls-remote", "--symref", "origin", "HEAD"}
	if branch != "" {
		query = append(query, "refs/heads/"+branch)
	}
	refs, err := a.longRunGit(ctx, cwd, nil, query...)
	if err != nil {
		return work, err
	}
	defaultBranch, remoteHead := "", ""
	for _, line := range strings.Split(refs, "\n") {
		value, ref, ok := strings.Cut(line, "\t")
		if !ok {
			continue
		}
		if name, symref := strings.CutPrefix(value, "ref: refs/heads/"); symref && ref == "HEAD" {
			defaultBranch = name
		} else if branch != "" && ref == "refs/heads/"+branch {
			remoteHead = value
		}
	}
	switch branch {
	case "":
		work.noBranch, remoteHead = "detached head", ""
	case defaultBranch:
		work.noBranch, remoteHead = "on the default branch "+branch, ""
	}
	if remoteHead != "" {
		// A head the clone does not know was pushed from elsewhere. A partial
		// clone must not fetch it to find out.
		at, err := a.longRunGit(ctx, cwd, []string{"GIT_NO_LAZY_FETCH=1"}, "log", "-1", "--format=%ct", remoteHead, "--")
		seconds, parseErr := strconv.ParseInt(strings.TrimSpace(at), 10, 64)
		if err != nil || parseErr != nil || time.Unix(seconds, 0).After(start) {
			work.pushed = true
			return work, nil
		}
	}
	status, err := a.longRunGit(ctx, cwd, nil, "status", "--porcelain", "--untracked-files=all")
	if err != nil {
		return work, err
	}
	work.changed = len(slices.DeleteFunc(strings.Split(status, "\n"), func(line string) bool { return line == "" }))
	unpushed := []string{"rev-list", "--count", "HEAD", "--not", "--remotes=origin"}
	if remoteHead != "" {
		unpushed = []string{"rev-list", "--count", remoteHead + "..HEAD"}
	}
	count, err := a.longRunGit(ctx, cwd, nil, unpushed...)
	if err != nil {
		return work, err
	}
	if work.unpushed, err = strconv.Atoi(strings.TrimSpace(count)); err != nil {
		return work, errors.New("git rev-list printed no count")
	}
	last, err := a.longRunGit(ctx, cwd, nil, "log", "-1", "--format=%h%x00%ct%x00%s", "HEAD", "--")
	if err != nil {
		return work, err
	}
	fields := strings.SplitN(strings.TrimRight(last, "\n"), "\x00", 3)
	if len(fields) != 3 {
		return work, errors.New("git log printed no commit")
	}
	seconds, err := strconv.ParseInt(fields[1], 10, 64)
	if err != nil {
		return work, errors.New("git log printed no commit time")
	}
	work.commit, work.committed = fields[0], time.Unix(seconds, 0)
	// A lane event is one line with no control byte (emit refuses one).
	words := strings.FieldsFunc(strings.ToValidUTF8(fields[2], ""), func(r rune) bool {
		return unicode.IsSpace(r) || unicode.IsControl(r)
	})
	work.subject = clip(strings.Join(words, " "), longRunSubjectBytes)
	return work, nil
}

// longRunSpan is a duration as hours and minutes, never below zero.
func longRunSpan(d time.Duration) string {
	d = max(d, 0)
	return fmt.Sprintf("%dh%02dm", d/time.Hour, d%time.Hour/time.Minute)
}

// tellLongRun sends the notice and records it. An emit that fails, or a record
// that cannot be written, is tried again no sooner than an hour later; the
// event id makes a repeated emit a duplicate, which counts as sent.
func (s *TaskPaneSweeper) tellLongRun(ctx context.Context, a *App, run longRun, work longRunWork) {
	now, j := a.Now(), run.job
	if s.longRunTried == nil {
		s.longRunTried = map[string]time.Time{}
	}
	s.longRunTried[j.ID] = now
	host, err := os.Hostname()
	if err != nil || host == "" {
		host = "unknown"
	}
	task := "no task"
	if j.Task != "" {
		task = "task " + j.Task
	}
	branch := ""
	if work.noBranch != "" {
		branch = "no branch of its own (" + work.noBranch + "), "
	}
	text := fmt.Sprintf("[panewire] long run with nothing pushed: job %s, %s, host %s, pane %s, %s since the start, %schanged files %d, commits not pushed %d, last commit %s \"%s\" (%s old), nothing was stopped",
		j.ID, task, host, j.Pane, longRunSpan(now.Sub(run.start)), branch, work.changed, work.unpushed, work.commit, work.subject, longRunSpan(now.Sub(work.committed)))
	eventID := "long-run-" + j.ID
	r := a.call(ctx, "panewire", "emit", "--kind", "lane.event", "--lane", cmp.Or(j.Owner, stalePaneFallbackLane), "--type", "findings",
		"--event-id", eventID, "--inbox-root", filepath.Dir(a.Jobs), "--text", text)
	if err := check(r, "panewire emit"); err != nil && !strings.Contains(r.Err, "duplicate event_id") {
		a.warn("long run notice of job %s not sent: %v", j.ID, err)
		return
	}
	if err := a.event(ctx, j.ID, LongRunToldKind, map[string]any{"event_id": eventID, "start_at": run.start.UTC().Format(time.RFC3339Nano)}); err != nil {
		a.warn("long run notice of job %s not recorded: %v", j.ID, err)
		return
	}
	delete(s.longRunTried, j.ID)
}
