package panewire

import (
	"path/filepath"
	"slices"
	"strings"
	"time"

	"github.com/mgh3326/panewire/internal/fleet"
)

type browserConfig struct {
	Scope string        `json:"scope"`
	Keep  []browserKeep `json:"keep"`
}

type browserKeep struct {
	Profile string `json:"profile"`
	Lane    string `json:"lane"`
}

type browserOwner struct {
	LinuxStart string
	Pane, Job  string
	Shell      browserID
	Seen, Gone time.Time
}

type browserPass struct {
	now    time.Time
	home   string
	config browserConfig
	shells map[browserID]string
	jobs   []fleet.BrowserJob
}

type browserRow struct {
	browserID
	Kind    string `json:"kind"`
	Name    string `json:"name"`
	Count   int    `json:"process_count"`
	Memory  int64  `json:"rss_bytes"`
	Profile string `json:"profile"`
	CWD     string `json:"cwd"`
	Pane    string `json:"owner_pane,omitempty"`
	Job     string `json:"job,omitempty"`
	Verdict string `json:"verdict"`
	Reason  string `json:"reason"`
}

const browserGrace = 10 * time.Minute

func browserFolder(path, home string) string {
	if path == "" {
		return ""
	}
	if resolved := browserPath(path); resolved != "" {
		path = resolved
	}
	home = browserPath(home)
	if rel, err := filepath.Rel(home, path); home != "" && err == nil {
		if rel == "." {
			return "~"
		}
		if rel != ".." && !strings.HasPrefix(rel, "../") {
			return "~/" + rel
		}
	}
	return path
}

func (pass browserPass) defaultProfile(p browserProc) bool {
	if p.kind != "browser" {
		return false
	}
	if p.profile == "" {
		return true
	}
	var folders []string
	switch p.name {
	case "Google Chrome", "chrome":
		// Linux channel launchers use a chrome binary and distinct roots.
		// See Chromium docs/user_data_dir.md.
		if p.name == "chrome" {
			for _, channel := range []string{"google-chrome-beta", "google-chrome-unstable"} {
				if browserPath(p.profile) == browserPath(filepath.Join(pass.home, ".config", channel)) {
					return true
				}
			}
		}
		folders = []string{"google-chrome", "Google/Chrome"}
	case "Google Chrome for Testing", "chrome-headless-shell":
		folders = []string{"google-chrome-for-testing", "Google/Chrome for Testing", "google-chrome", "Google/Chrome"}
	case "Chromium", "chromium":
		folders = []string{"chromium", "Chromium"}
	case "Microsoft Edge", "msedge":
		folders = []string{"microsoft-edge", "Microsoft Edge"}
	case "Brave Browser":
		folders = []string{"BraveSoftware/Brave-Browser"}
	case "firefox":
		return browserInside(filepath.Join(pass.home, ".mozilla/firefox"), p.profile) || browserInside(filepath.Join(pass.home, "Library/Application Support/Firefox"), p.profile)
	}
	for _, folder := range folders {
		for _, base := range []string{".config", "Library/Application Support"} {
			path := filepath.Join(pass.home, base, folder)
			if browserPath(p.profile) == browserPath(path) {
				return true
			}
		}
	}
	return false
}

// Profiles can be named before their last directory is created. Resolve
// the existing prefix, including links above a missing suffix.
func browserPath(path string) string {
	if !filepath.IsAbs(path) {
		return ""
	}
	// EvalSymlinks walks the input in order. In particular, resolving
	// link/.. can lead somewhere entirely different from dropping both.
	var suffix []string
	for {
		if resolved, err := filepath.EvalSymlinks(path); err == nil {
			for i := len(suffix) - 1; i >= 0; i-- {
				resolved = filepath.Join(resolved, suffix[i])
			}
			return resolved
		}
		dir, name := filepath.Split(strings.TrimRight(path, "/"))
		if dir == "" {
			return ""
		}
		suffix = append(suffix, name)
		path = dir
	}
}

func browserInside(root, path string) bool {
	if !filepath.IsAbs(root) || !filepath.IsAbs(path) {
		return false
	}
	root, path = browserPath(root), browserPath(path)
	return root != "" && path != "" && nodePathWithin(root, path)
}

// Every matching job must be old enough. A shared worktree may have both
// a completed job and a new one whose ledger has barely been created.
func (pass browserPass) folderJob(p browserProc) (string, bool) {
	var ended string
	for _, job := range pass.jobs {
		if browserInside(job.Dir, p.cwd) || browserInside(job.Dir, p.profile) || browserInside(job.Worktree, p.cwd) || browserInside(job.Worktree, p.profile) {
			if job.Ended.IsZero() || pass.now.Sub(job.Ended) < browserGrace {
				return job.ID, true
			}
			ended = job.ID
		}
	}
	return ended, false
}

func (pass browserPass) keptByLane(p browserProc) bool {
	for _, k := range pass.config.Keep {
		if browserInside(k.Profile, p.profile) {
			return true
		}
	}
	return false
}

// See docs/browser-cleanup.md for the ordered rules. The caller has already
// required a complete snapshot and committed the owner transaction (rule 1).
func (pass browserPass) judge(p browserProc, o browserOwner, live string) browserRow {
	row := browserRow{browserID: browserID{PID: p.PID, Started: p.Started}, Kind: p.kind, Name: p.name, Count: p.count, Memory: p.rss, Profile: browserFolder(p.profile, pass.home), CWD: browserFolder(p.cwd, pass.home), Pane: o.Pane, Job: o.Job, Verdict: "keep"}
	if pass.defaultProfile(p) {
		row.Profile = "default"
	} else if p.profile == "" {
		row.Profile = "none"
	}
	if pass.keptByLane(p) || slices.ContainsFunc(p.members, pass.keptByLane) {
		row.Reason = "named_by_lane"
		return row
	}
	switch {
	case live != "":
		row.Reason = "live_pane"
	case o.Pane != "" && pass.shells[o.Shell] == o.Pane:
		row.Reason = "owner_pane_open"
	case o.Pane != "" && (o.Gone.IsZero() || pass.now.Sub(o.Gone) < browserGrace):
		row.Reason = "grace"
	case o.Pane != "":
		row.Verdict, row.Reason = "would_quit", "owner_gone"
	default:
		job, protected := pass.folderJob(p)
		row.Job = job
		switch {
		case protected:
			row.Reason = "live_job_folder"
		case job != "":
			row.Verdict, row.Reason = "would_quit", "job_ended"
		case pass.config.Scope == "jobs":
			row.Reason = "not_from_a_job"
		case pass.now.Sub(p.Started) < 12*time.Hour:
			row.Reason = "young"
		default:
			for shell := range pass.shells {
				if shell.Started.Before(p.Started) {
					row.Reason = "may_be_live"
					return row
				}
			}
			row.Verdict, row.Reason = "would_quit", "no_owner"
		}
	}
	if row.Verdict == "would_quit" && pass.config.Scope == "jobs" && (row.Profile == "default" || slices.ContainsFunc(p.members, pass.defaultProfile)) {
		row.Verdict, row.Reason = "keep", "default_profile"
	}
	return row
}
