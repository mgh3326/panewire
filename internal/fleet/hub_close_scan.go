package fleet

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"os"
	"path/filepath"
)

// HubCloseScanner answers PendingHubCloseJobs for the daemon's periodic
// settle pass, and remembers the answer's inputs between passes. A job whose
// ledger folded clean (no open intent, or placement-only) on an earlier pass is
// not read again while its events directory lists the same files, with the
// same types, sizes and times. Ledger events are published once under a new
// name, so an appended intent always changes that listing. Pending jobs are
// never remembered, so an unreadable ledger is re-read on every pass. A job
// whose directory is gone drops out of the memory on the pass that finds it
// gone.
//
// The scanner is not safe for concurrent use: one daemon pass calls it.
type HubCloseScanner struct {
	jobs  string
	clean map[string]string // job id -> fingerprint of its last clean read
}

// HubCloseScanStats counts one scan's work.
type HubCloseScanStats struct {
	Dirs    int // job dirs with a valid id
	Read    int // ledgers whose events were listed and read
	Folded  int // ledgers folded
	Skipped int // ledgers answered from the memory without a read
}

// NewHubCloseScanner returns a scanner over the jobs root with no memory.
func NewHubCloseScanner(jobs string) *HubCloseScanner {
	return &HubCloseScanner{jobs: jobs, clean: map[string]string{}}
}

// Pending returns what PendingHubCloseJobs returns for the same root.
func (s *HubCloseScanner) Pending() ([]string, HubCloseScanStats, error) {
	entries, err := os.ReadDir(s.jobs)
	if err != nil {
		return nil, HubCloseScanStats{}, err
	}
	a := &App{Jobs: s.jobs}
	var st HubCloseScanStats
	var out []string
	next := make(map[string]string, len(s.clean))
	for _, entry := range entries {
		if !entry.IsDir() || !validID(entry.Name()) {
			continue
		}
		st.Dirs++
		id := entry.Name()
		// The fingerprint is taken before the read: an append that lands
		// between the two changes the listing, so the next pass reads again.
		fp, fpOK := hubCloseLedgerFingerprint(s.jobs, id)
		if fpOK && s.clean[id] == fp {
			next[id] = fp
			st.Skipped++
			continue
		}
		r := hubCloseLedgerRead(a, id)
		st.Read++
		if r.folded {
			st.Folded++
		}
		if r.pending {
			out = append(out, id)
			continue
		}
		if r.clean && fpOK {
			next[id] = fp
		}
	}
	s.clean = next
	return out, st, nil
}

// hubCloseLedgerFingerprint digests an events directory's listing: each
// entry's name, mode, size and modification time. It reports false when the
// directory cannot be listed the way events lists it, so such a ledger is
// always read.
func hubCloseLedgerFingerprint(jobs, id string) (string, bool) {
	dir := filepath.Join(jobs, id, "events")
	if noSymlinks(dir) != nil {
		return "", false
	}
	if st, err := os.Lstat(dir); err != nil || !st.IsDir() {
		return "", false
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		return "", false
	}
	h := sha256.New()
	for _, e := range entries {
		info, err := e.Info()
		if err != nil {
			return "", false
		}
		fmt.Fprintf(h, "%s\x00%d\x00%d\x00%d\n", e.Name(), uint32(info.Mode()), info.Size(), info.ModTime().UnixNano())
	}
	return hex.EncodeToString(h.Sum(nil)), true
}
