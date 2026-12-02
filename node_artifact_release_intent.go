package panewire

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"syscall"
	"time"
)

const (
	releaseHostIntentFile = "activation.json"
	releaseHostLockFile   = "activation.lock"
	releaseHostSelector   = "current"
	releaseHostIntentMax  = 32 << 10
)

var errReleaseUnknownSelector = errors.New("release selector does not select the expected executable")

type releaseHostIntent struct {
	Grant          ActivationPermit         `json:"grant"`
	Phase          releaseActivationPhase   `json:"phase"`
	PreviousLink   string                   `json:"previous_link"`
	PreviousTag    string                   `json:"previous_tag"`
	Predecessor    releaseArtifactRecord    `json:"predecessor"`
	Candidate      releaseArtifactRecord    `json:"candidate"`
	Events         []releaseActivationEvent `json:"events"`
	Services       []releaseServiceTarget   `json:"services,omitempty"`
	Baseline       []releaseServiceProcess  `json:"baseline,omitempty"`
	ReviewWaitFrom time.Time                `json:"review_wait_from,omitempty"`
	// Until is the saved deadline of the current phase. The supervisor sets
	// it when it enters prepared, armed, trial and rollback.
	Until time.Time `json:"until,omitzero"`
	// TrialRestart and RestoreRestart are journaled before the restart
	// command runs, so a crash never replays an ambiguous restart.
	TrialRestart   bool `json:"trial_restart,omitempty"`
	RestoreRestart bool `json:"restore_restart,omitempty"`
}

// Initialize just the private lock and journal directory. Opening the full
// staging store also cleans scratch and must remain under the preparation lock.
func (s *releaseArtifactStore) ensureReleaseDirectory() error {
	for _, dir := range []string{s.root, s.releaseDir()} {
		info, err := os.Lstat(dir)
		if errors.Is(err, os.ErrNotExist) {
			if err := makePrivateArtifactDir(dir); err != nil {
				return err
			}
			continue
		}
		if err != nil {
			return err
		}
		if !info.IsDir() || info.Mode().Perm()&0077 != 0 {
			return errors.New("unsafe release activation directory")
		}
	}
	return nil
}

type releaseActivationEvent struct {
	Kind string    `json:"kind"`
	At   time.Time `json:"at"`
}

func (i releaseHostIntent) valid() bool {
	o := i.Grant.Order
	asset, err := ReleaseAssetName(o.Release, o.Platform)
	return i.Grant.valid() && err == nil && i.Phase.known() &&
		i.PreviousTag == i.Grant.Incumbent &&
		fs.ValidPath(i.PreviousLink) && i.PreviousLink != "." && i.PreviousLink != releaseHostSelector &&
		i.Predecessor.Kind == releaseArtifactPredecessorKind && i.Predecessor.Size > 0 && releaseDigestPattern.MatchString(i.Predecessor.Digest) &&
		i.Candidate.Kind == releaseArtifactCandidateKind && i.Candidate.Size > 0 &&
		i.Candidate.Digest == o.Digest && i.Candidate.Tag == o.Release && i.Candidate.Platform == o.Platform &&
		i.Candidate.Asset == asset && len(i.Events) <= 8
}

func (s *releaseArtifactStore) hostIntent() (*releaseHostIntent, error) {
	dir, err := os.OpenRoot(s.releaseDir())
	if err != nil {
		return nil, err
	}
	defer dir.Close()
	var intent releaseHostIntent
	ok, err := readPrivateReleaseRecord(dir, releaseHostIntentFile, releaseHostIntentMax, &intent)
	if err != nil || !ok {
		return nil, err
	}
	if !intent.valid() {
		return nil, errors.New("invalid release activation journal")
	}
	return &intent, nil
}

func (s *releaseArtifactStore) writeHostIntent(intent releaseHostIntent) error {
	if !intent.valid() {
		return errors.New("invalid release activation checkpoint")
	}
	return writeArtifactRecord(filepath.Join(s.releaseDir(), releaseHostIntentFile), intent)
}

func readPrivateReleaseRecord(root *os.Root, name string, limit int64, target any) (bool, error) {
	info, err := root.Lstat(name)
	if errors.Is(err, os.ErrNotExist) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	if !info.Mode().IsRegular() || info.Mode().Perm() != 0600 || info.Size() > limit {
		return false, errors.New("unsafe release activation record")
	}
	file, err := root.Open(name)
	if err != nil {
		return false, err
	}
	defer file.Close()
	raw, err := io.ReadAll(io.LimitReader(file, limit+1))
	if err != nil {
		return false, err
	}
	if int64(len(raw)) > limit || !decodeNodeCommandStrict(raw, target) {
		return false, errors.New("invalid release activation record")
	}
	return true, nil
}

func (s *releaseArtifactStore) selectorMatchesIncumbent(ctx context.Context, intent releaseHostIntent) bool {
	root, err := os.OpenRoot(s.root)
	if err != nil {
		return false
	}
	defer root.Close()
	path, err := root.Readlink(releaseHostSelector)
	if err != nil || path != intent.PreviousLink {
		return false
	}
	file, err := root.OpenFile(path, os.O_RDONLY|syscall.O_NOFOLLOW|syscall.O_NONBLOCK, 0)
	if err != nil {
		return false
	}
	defer file.Close()
	before, err := file.Stat()
	if err != nil || !before.Mode().IsRegular() || before.Mode().Perm()&0100 == 0 || before.Size() != intent.Predecessor.Size {
		return false
	}
	hash := sha256.New()
	reader := &releaseContextReader{ctx: ctx, reader: file}
	if _, err := io.CopyN(hash, reader, before.Size()); err != nil || hex.EncodeToString(hash.Sum(nil)) != intent.Predecessor.Digest {
		return false
	}
	// The verified bytes must still belong to the entry selected by current.
	after, err := root.Lstat(path)
	if err != nil || !os.SameFile(before, after) || before.Mode() != after.Mode() ||
		before.Size() != after.Size() || !before.ModTime().Equal(after.ModTime()) {
		return false
	}
	selected, err := root.Readlink(releaseHostSelector)
	return err == nil && selected == path && ctx.Err() == nil
}

func (s *releaseArtifactStore) targetReleaseLink(intent releaseHostIntent) string {
	return filepath.Join("release", "candidates", intent.Candidate.Digest, intent.Candidate.Asset)
}

func (s *releaseArtifactStore) stagedPredecessorLink(intent releaseHostIntent) string {
	return filepath.Join("release", "predecessor", intent.Predecessor.Digest, releaseArtifactPredecessorName)
}

func (s *releaseArtifactStore) stagedPredecessorPath(intent releaseHostIntent) string {
	return filepath.Join(s.predecessorDigestDir(intent.Predecessor.Digest), releaseArtifactPredecessorName)
}

// selectorState classifies the live selector. The staged predecessor copy
// counts as the old executable only once a restore may have selected it.
func (s *releaseArtifactStore) selectorState(intent releaseHostIntent) releaseSelectorState {
	root, err := os.OpenRoot(s.root)
	if err != nil {
		return releaseSelectorUnreadable
	}
	defer root.Close()
	path, err := root.Readlink(releaseHostSelector)
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) || errors.Is(err, syscall.EINVAL) {
			return releaseSelectorUnknown
		}
		return releaseSelectorUnreadable
	}
	switch path {
	case intent.PreviousLink:
		return releaseSelectorPrevious
	case s.stagedPredecessorLink(intent):
		switch intent.Phase {
		case releaseRollback, releaseRollbackLocal, releaseRecoveryBlocked, releaseTerminal:
			return releaseSelectorPrevious
		}
		return releaseSelectorUnknown
	case s.targetReleaseLink(intent):
		return releaseSelectorTarget
	default:
		return releaseSelectorUnknown
	}
}

func releaseExecutableObservation(err error) releaseExecutableProof {
	if err == nil {
		return releaseExecutableVerified
	}
	var access *os.PathError
	if errors.As(err, &access) && !errors.Is(err, fs.ErrNotExist) {
		return releaseExecutableUnreadable
	}
	return releaseExecutableInvalid
}

// switchReleaseSelector atomically replaces the selector once it is proven to
// be in the from state, and only with an executable that verifies.
func (s *releaseArtifactStore) switchReleaseSelector(ctx context.Context, intent releaseHostIntent, from, to releaseSelectorState) error {
	if s.selectorState(intent) != from {
		return errReleaseUnknownSelector
	}
	link := intent.PreviousLink
	if to == releaseSelectorTarget {
		link = s.targetReleaseLink(intent)
		if err := verifyReleaseArtifactFile(filepath.Join(s.root, link), intent.Candidate); err != nil {
			return err
		}
	} else {
		if err := verifyReleaseArtifactFile(s.stagedPredecessorPath(intent), intent.Predecessor); err != nil {
			return errors.New("staged release predecessor cannot be verified")
		}
		if !s.releaseFileMatches(ctx, link, intent.Predecessor) {
			// The original is gone, changed, no longer executable or not a
			// regular file: restore the verified staged copy instead.
			link = s.stagedPredecessorLink(intent)
		}
	}
	root, err := os.OpenRoot(s.root)
	if err != nil {
		return err
	}
	defer root.Close()
	tmp := ".activation-" + s.newAttempt()
	if err := root.Symlink(link, tmp); err != nil {
		return err
	}
	defer root.Remove(tmp)
	if err := root.Rename(tmp, releaseHostSelector); err != nil {
		return err
	}
	return syncArtifactDirectory(s.root)
}

// releaseFileMatches reports whether the entry at path, relative to the store
// root, is still the executable the record names: a regular file, with an
// execute bit, of the recorded size and digest. It opens the entry without
// following a link or waiting for a writer, so a special file in its place
// answers false at once instead of blocking a rollback.
func (s *releaseArtifactStore) releaseFileMatches(ctx context.Context, path string, record releaseArtifactRecord) bool {
	root, err := os.OpenRoot(s.root)
	if err != nil {
		return false
	}
	defer root.Close()
	file, err := root.OpenFile(path, os.O_RDONLY|syscall.O_NOFOLLOW|syscall.O_NONBLOCK, 0)
	if err != nil {
		return false
	}
	defer file.Close()
	info, err := file.Stat()
	if err != nil || !info.Mode().IsRegular() || info.Mode().Perm()&0100 == 0 || info.Size() != record.Size {
		return false
	}
	hash := sha256.New()
	if _, err := io.CopyN(hash, &releaseContextReader{ctx: ctx, reader: file}, info.Size()); err != nil {
		return false
	}
	return hex.EncodeToString(hash.Sum(nil)) == record.Digest
}
