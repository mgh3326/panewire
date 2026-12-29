package fleet

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"github.com/mgh3326/panewire/internal/durable"
)

// Folders kept for their work (hk 11787, operator decision 662,
// docs/job-dir-ttl.md "Telling the owner lane"). Condition (f) keeps a finished
// job's dir for good, and only the kept listing says so. After the node's TTL
// pass this tells each such folder's owner lane once. It reads the pass's own
// result and the jobs root, and its record of a told folder lies outside the
// folder, so it is no activity there.

const (
	// jobDirToldDir, beside the jobs root, holds one <job>.json per told folder.
	jobDirToldDir = "job-dir-told"
	// jobDirToldLimit caps the folders of one message.
	jobDirToldLimit = 20
)

// jobDirKeptWork are the rows condition (f) kept, in the order of rows.
func jobDirKeptWork(rows []JobDirListingRow) []JobDirListingRow {
	var work []JobDirListingRow
	for _, row := range rows {
		if row.Reason == "work-copy" || row.Reason == "work-files" {
			work = append(work, row)
		}
	}
	return work
}

// TellKeptWork tells the owner lanes about the folders of l that no earlier
// pass told: one message a lane, its largest folders first. l is the listing of
// the pass p has just returned from, so none of that pass's locks is held. A dry
// run sends and records nothing. A folder is recorded only once its message is
// sent; what fails is tried again after a later pass, with one warning for a
// streak of failing passes.
func (p *JobDirTTL) TellKeptWork(ctx context.Context, a *App, l JobDirListing) {
	if !p.Apply {
		return
	}
	failed := false
	warn := func(format string, args ...any) {
		if !failed && !p.toldFailing {
			a.warn(format, args...)
		}
		failed = true
	}
	defer func() { p.toldFailing = failed }()

	inbox := filepath.Dir(a.Jobs)
	told := filepath.Join(inbox, jobDirToldDir)
	if err := forgetRemovedJobDirs(a.Jobs, told); err != nil {
		warn("record of a removed job folder not removed: %v", err)
	}
	lanes := map[string][]JobDirListingRow{}
	for _, row := range l.work {
		if _, err := os.Lstat(filepath.Join(told, row.Name+".json")); err == nil {
			continue
		}
		lane := row.Owner
		// "default" is what a spawn with no owner records (jobDirOwners).
		if lane == "" || lane == "default" {
			lane = stalePaneFallbackLane
		}
		if len(lanes[lane]) < jobDirToldLimit {
			lanes[lane] = append(lanes[lane], row)
		}
	}
	if len(lanes) == 0 {
		return
	}
	host, err := os.Hostname()
	if err != nil || host == "" {
		host = "unknown"
	}
	for _, lane := range slices.Sorted(maps.Keys(lanes)) {
		rows := lanes[lane]
		r := a.call(ctx, "panewire", "emit", "--kind", "lane.event", "--lane", lane, "--type", "findings",
			"--event-id", jobDirToldEventID(host, lane, rows), "--inbox-root", inbox, "--text", jobDirToldText(host, lane, rows))
		if err := check(r, "panewire emit"); err != nil && !strings.Contains(r.Err, "duplicate event_id") {
			warn("kept job folder notice to lane %s not sent: %v", lane, err)
			continue
		}
		for _, row := range rows {
			if err := recordJobDirTold(told, row, a.Now()); err != nil {
				warn("kept job folder notice of job %s not recorded: %v", row.Name, err)
			}
		}
	}
}

// jobDirToldEventID is the same for the same host, lane and set of folder
// names, so a notice sent again before its record is a duplicate.
func jobDirToldEventID(host, lane string, rows []JobDirListingRow) string {
	names := make([]string, len(rows))
	for i, row := range rows {
		names[i] = row.Name
	}
	slices.Sort(names)
	sum := sha256.Sum256([]byte(strings.Join(append([]string{host, lane}, names...), "\x00")))
	return "job-dir-kept-" + hex.EncodeToString(sum[:16])
}

// jobDirToldText is the notice. The dispose command names only the work-files
// folders, since it refuses a work copy, and takes --no-owner when one of them
// names no owner.
func jobDirToldText(host, lane string, rows []JobDirListingRow) string {
	var folders, dispose []string
	workCopy, noOwner := false, ""
	for _, row := range rows {
		// The gate reads a folder's shape before it keeps it for its work.
		var size int64
		if row.Bytes != nil {
			size = *row.Bytes
		}
		folders = append(folders, fmt.Sprintf("%s (%s, %d bytes)", row.Name, row.Reason, size))
		if row.Reason == "work-copy" {
			workCopy = true
			continue
		}
		dispose = append(dispose, row.Name)
		if row.Owner == "" || row.Owner == "default" {
			noOwner = " --no-owner"
		}
	}
	text := fmt.Sprintf("[panewire] finished job folders kept for their models, patches or work copy, host %s, largest first: %s. Nothing deletes these folders by itself.",
		host, strings.Join(folders, ", "))
	if len(dispose) > 0 {
		text += fmt.Sprintf(" For work-files: copy what is still needed, then run `panewire job-dirs dispose --lane %s --job %s --note TEXT%s` on that host to print the plan, and the same command with `--apply --plan ID` to delete exactly that plan.",
			lane, strings.Join(dispose, ","), noOwner)
	}
	if workCopy {
		text += " For work-copy, which `panewire job-dirs dispose` refuses: push or move the work, then remove the copy."
	}
	return text
}

// recordJobDirTold writes the record that row's folder was told at at.
func recordJobDirTold(told string, row JobDirListingRow, at time.Time) error {
	body, err := json.Marshal(struct {
		Job    string `json:"job"`
		Reason string `json:"reason"`
		At     string `json:"at"`
	}{row.Name, row.Reason, at.UTC().Format(time.RFC3339)})
	if err != nil {
		return err
	}
	if err := os.MkdirAll(told, 0700); err != nil {
		return err
	}
	return durable.ReplaceFileAtomically(filepath.Join(told, row.Name+".json"), ".told-*", body, 0600)
}

// forgetRemovedJobDirs removes the record of each folder the jobs root no
// longer lists. A listing that fails, in whole or in part, removes none.
func forgetRemovedJobDirs(jobs, told string) error {
	entries, err := os.ReadDir(jobs)
	if err != nil {
		return nil
	}
	listed := make(map[string]bool, len(entries))
	for _, entry := range entries {
		listed[entry.Name()] = true
	}
	// No record directory is no record; one that cannot be read shows when a
	// record is written there.
	records, err := os.ReadDir(told)
	if err != nil {
		return nil
	}
	for _, record := range records {
		job, ok := strings.CutSuffix(record.Name(), ".json")
		if !ok || !validID(job) || listed[job] {
			continue
		}
		if err := os.Remove(filepath.Join(told, record.Name())); err != nil {
			return err
		}
	}
	return nil
}
