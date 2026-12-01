package panewire

import (
	"context"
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
	TrialUntil     time.Time                `json:"trial_until"`
	RollbackUntil  time.Time                `json:"rollback_until"`
	TrialRestart   bool                     `json:"trial_restart"`
	TrialFailed    bool                     `json:"trial_failed"`
	RestoreRestart bool                     `json:"restore_restart"`
	RestoreFailed  bool                     `json:"restore_failed"`
	Events         []releaseActivationEvent `json:"events"`
	Services       []releaseServiceTarget   `json:"services,omitempty"`
	Baseline       []releaseServiceProcess  `json:"baseline,omitempty"`
	ReviewWaitFrom time.Time                `json:"review_wait_from,omitempty"`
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
	return i.Grant.valid() && err == nil &&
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

func (s *releaseArtifactStore) targetReleaseLink(intent releaseHostIntent) string {
	return filepath.Join("release", "candidates", intent.Candidate.Digest, intent.Candidate.Asset)
}

func (s *releaseArtifactStore) stagedPredecessorLink(intent releaseHostIntent) string {
	return filepath.Join("release", "predecessor", intent.Predecessor.Digest, releaseArtifactPredecessorName)
}

func (s *releaseArtifactStore) stagedPredecessorPath(intent releaseHostIntent) string {
	return filepath.Join(s.predecessorDigestDir(intent.Predecessor.Digest), releaseArtifactPredecessorName)
}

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
		if intent.Phase == releaseRollback || intent.Phase == releaseRollbackLocal || intent.Phase == releaseTerminal {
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
		digest, size, err := releaseExecutableDigest(ctx, filepath.Join(s.root, link))
		if err != nil || digest != intent.Predecessor.Digest || size != intent.Predecessor.Size {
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
