package fleet

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"
	"syscall"

	"github.com/mgh3326/panewire/internal/durable"
)

// refreshSubmission dates the saved request on every send, including a
// replay whose response may be lost. Write first, then check the live path
// before POST: expiry sees a newer inventory if it renames after the check,
// and a write through a root already renamed cannot authorize a send.
func refreshSubmission(dir string, request Submission) error {
	root, err := os.OpenRoot(dir)
	if err != nil {
		return err
	}
	defer root.Close()
	directory, err := os.Lstat(dir)
	if err != nil || !directory.IsDir() {
		return errors.New("submission directory moved before refresh")
	}
	const name = "submission.json"
	// Disposal may have won and another submission recreated the directory
	// since saveSubmission. Never overwrite its different request key.
	f, err := root.OpenFile(name, os.O_RDONLY|syscall.O_NOFOLLOW|syscall.O_NONBLOCK, 0)
	if err != nil {
		return err
	}
	defer f.Close()
	info, err := f.Stat()
	if err != nil || !info.Mode().IsRegular() || info.Mode().Perm()&0077 != 0 {
		return errors.New("unsafe submission receipt")
	}
	raw, err := io.ReadAll(io.LimitReader(f, (1<<20)+1))
	var saved Submission
	if err != nil || len(raw) > 1<<20 || json.Unmarshal(raw, &saved) != nil || saved.RequestID != request.RequestID {
		return errors.New("submission receipt changed before sending")
	}
	if err = durable.ReplaceFileAtomicallyInRootSynced(root, name, raw, 0600); err != nil {
		return err
	}
	written, err := root.Lstat(name)
	if err != nil {
		return err
	}
	current, err := os.Lstat(filepath.Join(dir, name))
	if err != nil || !written.Mode().IsRegular() || !os.SameFile(written, current) {
		return errors.New("submission receipt moved before sending")
	}
	return nil
}

// Save before sending. A response can be lost after the hub commits; rerunning
// the same command must replay the same key and exact payload, not launch again.
func (a *App) saveSubmission(request Submission) (Submission, error) {
	spawn, err := ValidateSubmission(request)
	if err != nil {
		return Submission{}, err
	}
	// The receipt below creates jobs/<job> on the submitting host before the
	// hub dispatches, so the case guard and its no-clobber identity claim run
	// here too (hk 4824).
	if err = checkJobDirCase(a.Jobs, spawn.Job); err != nil {
		return Submission{}, err
	}
	if err = claimJobDirIdentity(a.Jobs, spawn.Job); err != nil {
		return Submission{}, err
	}
	if err = os.MkdirAll(a.Jobs, 0700); err != nil {
		return Submission{}, err
	}
	root, err := filepath.EvalSymlinks(a.Jobs)
	if err != nil {
		return Submission{}, err
	}
	path := filepath.Join(root, spawn.Job, "submission.json")
	if err = noSymlinks(path); err != nil {
		return Submission{}, fail(exitStateConflict, "unsafe submission receipt; inspect the job directory before retrying")
	}
	if err = os.MkdirAll(filepath.Dir(path), 0700); err != nil {
		return Submission{}, err
	}
	raw, err := json.Marshal(request)
	if err != nil {
		return Submission{}, err
	}
	temporary, err := durable.WriteSyncedTemporaryFile(filepath.Dir(path), ".submission-*.tmp", raw, 0600)
	if err != nil {
		return Submission{}, err
	}
	defer os.Remove(temporary)
	err = os.Link(temporary, path)
	if errors.Is(err, os.ErrExist) {
		info, e := os.Lstat(path)
		if e != nil || !info.Mode().IsRegular() || info.Mode().Perm()&0077 != 0 || info.Size() > 1<<20 {
			return Submission{}, fail(exitStateConflict, "submission receipt is not a private regular file; inspect the existing hub operation before repairing it")
		}
		old, e := os.ReadFile(path)
		var saved Submission
		if e != nil || json.Unmarshal(old, &saved) != nil {
			return Submission{}, fail(exitStateConflict, "submission receipt is incomplete; inspect the existing hub job before repairing it")
		}
		request.RequestID = saved.RequestID
		normalized, _ := json.Marshal(request)
		canonical, _ := json.Marshal(saved)
		if !bytes.Equal(normalized, canonical) {
			return Submission{}, fail(exitDuplicate, "saved submission differs from this command; replay the original flags and brief, or use a new job id for independent work")
		}
		return saved, syncSubmissionDirectory(filepath.Dir(path))
	}
	if err != nil {
		return Submission{}, err
	}
	return request, syncSubmissionDirectory(filepath.Dir(path))
}

func syncSubmissionDirectory(path string) error {
	dir, err := os.Open(path)
	if err != nil {
		return err
	}
	return errors.Join(dir.Sync(), dir.Close())
}
