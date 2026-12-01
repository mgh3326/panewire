package panewire

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"

	"github.com/mgh3326/panewire/internal/durable"
)

// stageReleasePredecessor copies the running executable into the same private
// store as its predecessor record. The copy is fsynced and verified against
// the source digest before the record and copy are published together by one
// directory rename. This slice only writes the copy; switching the selector
// and restarting belong to the enrolling transaction. The source is opened
// read-only and is never modified.
func (s *releaseArtifactStore) stageReleasePredecessor(ctx context.Context, source string) (releaseArtifactRecord, error) {
	if source == "" || !filepath.IsAbs(source) {
		return releaseArtifactRecord{}, refuseReleaseArtifact("predecessor source must be an absolute path")
	}
	info, err := os.Lstat(source)
	if err != nil {
		return releaseArtifactRecord{}, refuseReleaseArtifact("predecessor source is unreadable")
	}
	if !info.Mode().IsRegular() {
		return releaseArtifactRecord{}, refuseReleaseArtifact("predecessor source is not a regular file")
	}
	digest, size, err := releaseExecutableDigest(ctx, source)
	if err != nil {
		return releaseArtifactRecord{}, fmt.Errorf("release predecessor: %w", err)
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	if record, ok := s.verifiedPredecessor(source, digest); ok {
		return record, nil
	}

	scratch := filepath.Join(s.tmpDir(), s.newAttempt())
	if err := os.Mkdir(scratch, 0700); err != nil {
		return releaseArtifactRecord{}, err
	}
	defer os.RemoveAll(scratch)

	copyName := filepath.Join(scratch, releaseArtifactPredecessorName)
	copiedDigest, copiedSize, err := copyReleaseExecutable(ctx, source, copyName)
	if err != nil {
		return releaseArtifactRecord{}, fmt.Errorf("release predecessor: %w", err)
	}
	if copiedDigest != digest || copiedSize != size {
		return releaseArtifactRecord{}, refuseReleaseArtifact("predecessor source changed while it was copied")
	}

	record := releaseArtifactRecord{
		Kind:     releaseArtifactPredecessorKind,
		Digest:   digest,
		Size:     size,
		Source:   source,
		StagedAt: s.now().UTC(),
	}
	if err := verifyReleaseArtifactFile(copyName, record); err != nil {
		return releaseArtifactRecord{}, fmt.Errorf("release predecessor: %w", err)
	}
	recordRaw, err := json.Marshal(record)
	if err != nil {
		return releaseArtifactRecord{}, err
	}
	if err := durable.ReplaceFileAtomically(filepath.Join(scratch, releaseArtifactRecordName), ".record-*", recordRaw, 0600); err != nil {
		return releaseArtifactRecord{}, err
	}

	published, err := publishReleaseArtifactDir(scratch, s.predecessorDigestDir(digest), s.predecessorDir())
	if err != nil {
		return releaseArtifactRecord{}, err
	}
	if !published {
		if existing, ok := s.verifiedPredecessor(source, digest); ok {
			return existing, nil
		}
		if err := s.quarantineReleaseArtifactDir(s.predecessorDigestDir(digest)); err != nil {
			return releaseArtifactRecord{}, err
		}
		published, err = publishReleaseArtifactDir(scratch, s.predecessorDigestDir(digest), s.predecessorDir())
		if err != nil {
			return releaseArtifactRecord{}, err
		}
		if !published {
			return releaseArtifactRecord{}, refuseReleaseArtifact("store holds a different predecessor for digest %s", digest)
		}
	}
	return record, nil
}

// releaseExecutableDigest hashes the source without changing it.
func releaseExecutableDigest(ctx context.Context, source string) (string, int64, error) {
	file, err := os.Open(source)
	if err != nil {
		return "", 0, err
	}
	defer file.Close()
	hash := sha256.New()
	size, err := io.Copy(hash, &releaseContextReader{ctx: ctx, reader: file})
	if err != nil {
		return "", 0, err
	}
	return hex.EncodeToString(hash.Sum(nil)), size, nil
}

// copyReleaseExecutable streams source into a new private file at dest. dest
// carries its final mode before the first byte and is fsynced before it can
// be published.
func copyReleaseExecutable(ctx context.Context, source, dest string) (string, int64, error) {
	in, err := os.Open(source)
	if err != nil {
		return "", 0, err
	}
	defer in.Close()
	out, err := os.OpenFile(dest, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0700)
	if err != nil {
		return "", 0, err
	}
	fail := func(err error) (string, int64, error) {
		_ = out.Close()
		_ = os.Remove(dest)
		return "", 0, err
	}
	if err := out.Chmod(0700); err != nil {
		return fail(err)
	}
	hash := sha256.New()
	size, err := io.Copy(io.MultiWriter(out, hash), &releaseContextReader{ctx: ctx, reader: in})
	if err != nil {
		return fail(err)
	}
	if err := out.Sync(); err != nil {
		return fail(err)
	}
	if err := out.Close(); err != nil {
		_ = os.Remove(dest)
		return "", 0, err
	}
	return hex.EncodeToString(hash.Sum(nil)), size, nil
}

// releaseContextReader stops a long copy when the caller gives up.
type releaseContextReader struct {
	ctx    context.Context
	reader io.Reader
}

func (r *releaseContextReader) Read(p []byte) (int, error) {
	if err := r.ctx.Err(); err != nil {
		return 0, err
	}
	return r.reader.Read(p)
}
