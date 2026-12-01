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

type releaseActivationPhase string

const (
	releaseStaged   releaseActivationPhase = "staged"
	releaseTerminal releaseActivationPhase = "terminal"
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
