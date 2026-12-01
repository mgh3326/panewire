package panewire

import (
	"errors"
	"os"
	"path/filepath"
)

type releaseRejectedDigest struct {
	Digest  string `json:"digest"`
	Release string `json:"release"`
}

func (s *releaseArtifactStore) rejectReleaseDigest(o NodeReleaseOrder) error {
	return writeArtifactRecord(filepath.Join(s.releaseDir(), "rejected", o.Digest+".json"), releaseRejectedDigest{Digest: o.Digest, Release: o.Release})
}

func (s *releaseArtifactStore) releaseDigestRejected(o NodeReleaseOrder) (bool, error) {
	root, err := os.OpenRoot(s.releaseDir())
	if err != nil {
		return false, err
	}
	defer root.Close()
	var r releaseRejectedDigest
	found, err := readPrivateReleaseRecord(root, filepath.Join("rejected", o.Digest+".json"), releaseConfigLimit, &r)
	if !found || err != nil {
		return false, err
	}
	if r.Digest != o.Digest || !releaseTagPattern.MatchString(r.Release) {
		return false, errors.New("invalid release digest refusal")
	}
	return true, nil
}
