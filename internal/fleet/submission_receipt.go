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

// A POST may still commit after the caller loses the response. Keep the
// receipt pinned until a replay confirms this request at the hub.
const submissionPending = ".panewire-submission-pending"

func markSubmissionPending(dir, requestID string) error {
	// A brief can already occupy this name. Publish without replacing it,
	// just as saveSubmission publishes the receipt under the job id.
	path := filepath.Join(dir, submissionPending)
	temp, err := durable.WriteSyncedTemporaryFile(dir, ".submission-*.tmp", []byte(requestID), 0600)
	if err != nil {
		return err
	}
	defer os.Remove(temp)
	if err = os.Link(temp, path); errors.Is(err, os.ErrExist) {
		if !submissionMarkerMatches(path, requestID) {
			return errors.New("pending submission path is occupied by another file")
		}
	} else if err != nil {
		return err
	}
	return syncSubmissionDirectory(dir)
}

func submissionMarkerMatches(path, requestID string) bool {
	f, err := os.OpenFile(path, os.O_RDONLY|syscall.O_NOFOLLOW|syscall.O_NONBLOCK, 0)
	if err != nil {
		return false
	}
	defer f.Close()
	info, err := f.Stat()
	if err != nil || !info.Mode().IsRegular() || info.Mode().Perm() != 0600 {
		return false
	}
	body, err := io.ReadAll(io.LimitReader(f, int64(len(requestID)+1)))
	return err == nil && string(body) == requestID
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
