package panewire

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	"github.com/mgh3326/panewire/internal/durable"
)

// releaseStageRequest is one staging request: a canonical stable tag, one
// published platform, the digest the caller has pinned for that asset, and
// the release origin from configuration. An empty origin means release
// fetching is off.
type releaseStageRequest struct {
	Tag      string
	Platform string
	Digest   string
	Origin   string
}

// releaseArtifactRefusal is a definitive refusal: repeating the same request
// against the same release content cannot succeed, so it is never retried.
type releaseArtifactRefusal struct {
	reason string
}

func (e *releaseArtifactRefusal) Error() string {
	return "release artifact refused: " + e.reason
}

// releaseArtifactDeferral is a transient failure the caller may retry later
// with bounded backoff: the store keeps no state from it.
type releaseArtifactDeferral struct {
	reason string
	err    error
}

func (e *releaseArtifactDeferral) Error() string {
	if e.err == nil {
		return "release artifact deferred: " + e.reason
	}
	return "release artifact deferred: " + e.reason + ": " + e.err.Error()
}

func (e *releaseArtifactDeferral) Unwrap() error { return e.err }

func refuseReleaseArtifact(format string, args ...any) error {
	return &releaseArtifactRefusal{reason: fmt.Sprintf(format, args...)}
}

func deferReleaseArtifact(reason string, err error) error {
	return &releaseArtifactDeferral{reason: reason, err: err}
}

var errReleaseArtifactRedirectLimit = errors.New("release artifact redirect bound exceeded")

// Staging write boundaries. The candidate and its record are written inside a
// private scratch directory and published to the store by one directory
// rename, so every boundary before publication leaves no visible candidate
// and every boundary after it leaves a complete, verified one.
const (
	releaseBoundaryCandidateWritten = "candidate-written"
	releaseBoundaryRecordWritten    = "record-written"
	releaseBoundaryVerified         = "verified"
	releaseBoundaryBeforePublish    = "before-publish"
	releaseBoundaryPublished        = "published"
)

// releaseStageBoundaries is every write boundary a test kills staging at.
var releaseStageBoundaries = []string{
	releaseBoundaryCandidateWritten,
	releaseBoundaryRecordWritten,
	releaseBoundaryVerified,
	releaseBoundaryBeforePublish,
	releaseBoundaryPublished,
}

// releaseStageHooks is the test hook that simulates the process dying at a
// write boundary. Production staging leaves it nil.
type releaseStageHooks struct {
	After func(boundary string) error
}

func (s *releaseArtifactStore) boundary(name string) error {
	if s.hooks == nil || s.hooks.After == nil {
		return nil
	}
	if err := s.hooks.After(name); err != nil {
		return fmt.Errorf("release artifact staging stopped at %s: %w", name, err)
	}
	return nil
}

// stageReleaseCandidate fetches the exact tagged asset and SHA256SUMS from the
// configured origin, requires one manifest entry that matches both the
// manifest and the pinned digest, requires the candidate's own bounded version
// stamp to equal the tag, and publishes the executable with its typed record.
// A timeout, 5xx or read failure is a deferral that retries with bounded
// backoff; a bytes, digest or stamp mismatch is a refusal remembered for this
// digest in this store. The release origin is only ever the configured value,
// never a URL read from a response.
func (s *releaseArtifactStore) stageReleaseCandidate(ctx context.Context, req releaseStageRequest) (releaseArtifactRecord, error) {
	req.Origin = strings.TrimRight(req.Origin, "/")
	if err := validateReleaseStageRequest(req); err != nil {
		return releaseArtifactRecord{}, err
	}
	asset, err := ReleaseAssetName(req.Tag, req.Platform)
	if err != nil {
		return releaseArtifactRecord{}, refuseReleaseArtifact("%v", err)
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	if record, ok := s.verifiedCandidate(req, asset); ok {
		return record, nil
	}
	// Refusal memory suppresses fetching, not a candidate that already verifies
	// in this store.
	if _, refused := s.refused[req.Digest]; refused {
		return releaseArtifactRecord{}, refuseReleaseArtifact("digest %s was refused earlier in this store", req.Digest)
	}

	manifestURL, err := releaseArtifactOriginURL(req.Origin, req.Tag, "SHA256SUMS")
	if err != nil {
		return releaseArtifactRecord{}, err
	}
	assetURL, err := releaseArtifactOriginURL(req.Origin, req.Tag, asset)
	if err != nil {
		return releaseArtifactRecord{}, err
	}

	manifest, err := s.fetchReleaseArtifact(ctx, manifestURL, s.maxManifestBytes)
	if err != nil {
		return releaseArtifactRecord{}, err
	}
	manifestDigest, err := releaseManifestEntry(manifest, asset)
	if err != nil {
		return releaseArtifactRecord{}, err
	}
	if manifestDigest != req.Digest {
		s.refused[req.Digest] = struct{}{}
		return releaseArtifactRecord{}, refuseReleaseArtifact("manifest digest %s differs from pinned digest %s", manifestDigest, req.Digest)
	}

	body, err := s.fetchReleaseArtifact(ctx, assetURL, s.maxAssetBytes)
	if err != nil {
		return releaseArtifactRecord{}, err
	}
	if bodyDigest := releaseArtifactBodyDigest(body); bodyDigest != manifestDigest {
		s.refused[req.Digest] = struct{}{}
		return releaseArtifactRecord{}, refuseReleaseArtifact("asset bytes hash to %s, manifest says %s", bodyDigest, manifestDigest)
	}

	record := releaseArtifactRecord{
		Kind:     releaseArtifactCandidateKind,
		Tag:      req.Tag,
		Platform: req.Platform,
		Digest:   req.Digest,
		Asset:    asset,
		Size:     int64(len(body)),
		Origin:   req.Origin,
		StagedAt: s.now().UTC(),
	}
	recordRaw, err := json.Marshal(record)
	if err != nil {
		return releaseArtifactRecord{}, err
	}

	scratch := filepath.Join(s.tmpDir(), s.newAttempt())
	if err := os.Mkdir(scratch, 0700); err != nil {
		return releaseArtifactRecord{}, err
	}
	killed := false
	defer func() {
		// A boundary error stands for the process dying there, so its scratch
		// directory is left behind, as after a crash. Every other failure
		// removes it.
		if !killed {
			_ = os.RemoveAll(scratch)
		}
	}()

	// The candidate takes its final mode before any byte is written and is
	// fsynced (durable.ReplaceFileAtomically) before it can become visible.
	candidate := filepath.Join(scratch, asset)
	if err := durable.ReplaceFileAtomically(candidate, ".candidate-*", body, 0700); err != nil {
		return releaseArtifactRecord{}, err
	}
	if err := s.boundary(releaseBoundaryCandidateWritten); err != nil {
		killed = true
		return releaseArtifactRecord{}, err
	}

	if err := durable.ReplaceFileAtomically(filepath.Join(scratch, releaseArtifactRecordName), ".record-*", recordRaw, 0600); err != nil {
		return releaseArtifactRecord{}, err
	}
	if err := s.boundary(releaseBoundaryRecordWritten); err != nil {
		killed = true
		return releaseArtifactRecord{}, err
	}

	if err := verifyReleaseArtifactFile(candidate, record); err != nil {
		return releaseArtifactRecord{}, fmt.Errorf("release artifact staging: %w", err)
	}
	if err := s.boundary(releaseBoundaryVerified); err != nil {
		killed = true
		return releaseArtifactRecord{}, err
	}

	stamp, err := s.releaseArtifactStamp(ctx, candidate)
	if err != nil {
		var refusal *releaseArtifactRefusal
		if errors.As(err, &refusal) {
			s.refused[req.Digest] = struct{}{}
		}
		return releaseArtifactRecord{}, err
	}
	if stamp != req.Tag {
		s.refused[req.Digest] = struct{}{}
		return releaseArtifactRecord{}, refuseReleaseArtifact("candidate version stamp %q differs from tag %s", stamp, req.Tag)
	}

	if err := s.boundary(releaseBoundaryBeforePublish); err != nil {
		killed = true
		return releaseArtifactRecord{}, err
	}
	published, err := publishReleaseArtifactDir(scratch, s.candidateDir(req.Digest), s.candidatesDir())
	if err != nil {
		return releaseArtifactRecord{}, err
	}
	if !published {
		// A complete candidate for this digest already exists. A directory
		// that no longer verifies (bit rot, a truncated or chmod-ed file, an
		// unreadable record) is moved aside so the verified scratch copy can
		// replace it; the quarantined directory waits under release/tmp for
		// inspection until the next store open sweeps it.
		if existing, ok := s.verifiedCandidate(req, asset); ok {
			return existing, nil
		}
		if err := s.quarantineReleaseArtifactDir(s.candidateDir(req.Digest)); err != nil {
			return releaseArtifactRecord{}, err
		}
		published, err = publishReleaseArtifactDir(scratch, s.candidateDir(req.Digest), s.candidatesDir())
		if err != nil {
			return releaseArtifactRecord{}, err
		}
		if !published {
			return releaseArtifactRecord{}, refuseReleaseArtifact("store holds a different candidate for digest %s", req.Digest)
		}
	}
	if err := s.boundary(releaseBoundaryPublished); err != nil {
		killed = true
		return releaseArtifactRecord{}, err
	}
	return record, nil
}

func validateReleaseStageRequest(req releaseStageRequest) error {
	if req.Origin == "" {
		return refuseReleaseArtifact("release origin is not configured")
	}
	if _, err := ReleaseAssetName(req.Tag, req.Platform); err != nil {
		return refuseReleaseArtifact("%v", err)
	}
	if !releasePlatformMatchesHost(req.Platform) {
		return refuseReleaseArtifact("platform %s is not this host's platform %s", req.Platform, releaseHostPlatform())
	}
	if !releaseDigestPattern.MatchString(req.Digest) {
		return refuseReleaseArtifact("pinned digest %q is not a lowercase sha256 digest", req.Digest)
	}
	_, err := releaseArtifactOriginURL(req.Origin, req.Tag, "SHA256SUMS")
	return err
}

// publishReleaseArtifactDir makes a complete scratch directory visible under
// its final name with one rename, then fsyncs the parent. It reports false
// when the final name already exists.
func publishReleaseArtifactDir(scratch, dir, parent string) (bool, error) {
	if err := os.Rename(scratch, dir); err != nil {
		if errors.Is(err, fs.ErrExist) || errors.Is(err, syscall.ENOTEMPTY) {
			return false, nil
		}
		return false, err
	}
	if err := syncArtifactDirectory(parent); err != nil {
		return true, err
	}
	return true, nil
}

// quarantineReleaseArtifactDir moves a published directory that no longer
// verifies under release/tmp, out of the store's published names. The scratch
// sweep on the next store open removes it.
func (s *releaseArtifactStore) quarantineReleaseArtifactDir(dir string) error {
	quarantine := filepath.Join(s.tmpDir(), "quarantine-"+s.newAttempt())
	if err := os.Rename(dir, quarantine); err != nil {
		return err
	}
	return errors.Join(syncArtifactDirectory(filepath.Dir(dir)), syncArtifactDirectory(s.tmpDir()))
}

// releaseManifestEntry returns the single SHA256SUMS digest for asset. A
// duplicate entry, a missing entry and a malformed line are refusals.
func releaseManifestEntry(manifest []byte, asset string) (string, error) {
	digest := ""
	for index, line := range strings.Split(strings.TrimSuffix(string(manifest), "\n"), "\n") {
		if line == "" {
			continue
		}
		sum, name, ok := cutReleaseManifestLine(line)
		if !ok {
			return "", refuseReleaseArtifact("SHA256SUMS line %d is malformed", index+1)
		}
		if name != asset {
			continue
		}
		if digest != "" {
			return "", refuseReleaseArtifact("SHA256SUMS has duplicate entries for %s", asset)
		}
		digest = sum
	}
	if digest == "" {
		return "", refuseReleaseArtifact("SHA256SUMS has no entry for %s", asset)
	}
	return digest, nil
}

// cutReleaseManifestLine parses one sha256sum line: the digest, one or two
// spaces, an optional binary-mode marker, and a bare file name.
func cutReleaseManifestLine(line string) (sum, name string, ok bool) {
	sum, rest, found := strings.Cut(line, " ")
	if !found || !releaseDigestPattern.MatchString(sum) {
		return "", "", false
	}
	name = strings.TrimPrefix(strings.TrimPrefix(rest, " "), "*")
	if name == "" || strings.ContainsAny(name, `/\`) {
		return "", "", false
	}
	return sum, name, true
}

func releaseArtifactBodyDigest(body []byte) string {
	sum := sha256.Sum256(body)
	return hex.EncodeToString(sum[:])
}

// fetchReleaseArtifact fetches one URL under the size bound, retrying a
// deferral with bounded backoff. A refusal is never retried.
func (s *releaseArtifactStore) fetchReleaseArtifact(ctx context.Context, rawURL string, limit int64) ([]byte, error) {
	attempts := max(s.attempts, 1)
	var last error
	for attempt := range attempts {
		if attempt > 0 {
			if err := s.sleep(ctx, s.retryDelay<<(attempt-1)); err != nil {
				return nil, deferReleaseArtifact("retry wait ended", err)
			}
		}
		body, err := s.fetchReleaseArtifactOnce(ctx, rawURL, limit)
		if err == nil {
			return body, nil
		}
		var refusal *releaseArtifactRefusal
		if errors.As(err, &refusal) {
			return nil, err
		}
		last = err
	}
	return nil, last
}

func (s *releaseArtifactStore) fetchReleaseArtifactOnce(ctx context.Context, rawURL string, limit int64) ([]byte, error) {
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, rawURL, nil)
	if err != nil {
		return nil, refuseReleaseArtifact("bad release URL")
	}
	response, err := s.client.Do(request)
	if err != nil {
		if errors.Is(err, errReleaseArtifactRedirectLimit) {
			return nil, refuseReleaseArtifact("more than %d redirects", s.maxRedirects)
		}
		return nil, deferReleaseArtifact("fetch failed", err)
	}
	defer response.Body.Close()
	if response.StatusCode >= 500 || response.StatusCode == http.StatusTooManyRequests {
		return nil, deferReleaseArtifact(fmt.Sprintf("release origin answered %d", response.StatusCode), nil)
	}
	if response.StatusCode != http.StatusOK {
		return nil, refuseReleaseArtifact("release origin answered %d", response.StatusCode)
	}
	if limit <= 0 {
		return nil, refuseReleaseArtifact("size bound is not set")
	}
	if response.ContentLength > limit {
		return nil, refuseReleaseArtifact("release body exceeds %d bytes", limit)
	}
	body, err := io.ReadAll(io.LimitReader(response.Body, limit+1))
	if err != nil {
		return nil, deferReleaseArtifact("read failed", err)
	}
	if int64(len(body)) > limit {
		return nil, refuseReleaseArtifact("release body exceeds %d bytes", limit)
	}
	return body, nil
}

// releaseArtifactStamp runs the candidate's own version command under a
// bounded context and output, so a wrong build cannot be staged as the tag.
// A caller cancellation, the stamp timeout, a signal-killed child or a failure
// to start the process is a deferral: the candidate was never judged. A stamp
// that ran and exited non-zero, printed more than the output bound, printed
// the wrong tag, or cannot execute on this host is a definitive refusal.
func (s *releaseArtifactStore) releaseArtifactStamp(ctx context.Context, candidate string) (string, error) {
	ctx, cancel := context.WithTimeout(ctx, s.stampTimeout)
	defer cancel()
	stdout := &releaseLimitedBuffer{limit: s.stampBytes}
	command := exec.CommandContext(ctx, candidate, "version")
	command.Dir = filepath.Dir(candidate)
	command.Env = []string{}
	command.Stdout = stdout
	command.Stderr = io.Discard
	err := command.Run()
	if err != nil && ctx.Err() != nil {
		return "", deferReleaseArtifact("candidate version stamp did not finish", ctx.Err())
	}
	if stdout.overflow || errors.Is(err, errReleaseArtifactStampOutput) {
		return "", refuseReleaseArtifact("candidate version stamp exceeds %d bytes", s.stampBytes)
	}
	if err != nil {
		var exitError *exec.ExitError
		if errors.As(err, &exitError) {
			signaled := exitError.ExitCode() == -1
			if state, ok := exitError.Sys().(syscall.WaitStatus); ok {
				signaled = signaled || state.Signaled()
			}
			if signaled {
				return "", deferReleaseArtifact("candidate version stamp was killed by a signal", err)
			}
			return "", refuseReleaseArtifact("candidate version stamp exited %d", exitError.ExitCode())
		}
		if releaseArtifactStartUnsupported(err) {
			return "", refuseReleaseArtifact("candidate version stamp cannot execute on this host: %v", err)
		}
		return "", deferReleaseArtifact("candidate version stamp could not start", err)
	}
	return strings.TrimSpace(string(stdout.buf)), nil
}

// errReleaseArtifactStampOutput is the sentinel a stamp that prints more than
// the bound fails with.
var errReleaseArtifactStampOutput = errors.New("release artifact stamp output exceeds bound")

type releaseLimitedBuffer struct {
	buf      []byte
	limit    int64
	overflow bool
}

func (b *releaseLimitedBuffer) Write(p []byte) (int, error) {
	if b.overflow {
		return 0, errReleaseArtifactStampOutput
	}
	if int64(len(b.buf))+int64(len(p)) > b.limit {
		b.overflow = true
		return 0, errReleaseArtifactStampOutput
	}
	b.buf = append(b.buf, p...)
	return len(p), nil
}

func sleepReleaseArtifact(ctx context.Context, delay time.Duration) error {
	if delay <= 0 {
		return ctx.Err()
	}
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}
