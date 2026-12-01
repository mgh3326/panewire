package panewire

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"
)

// The release staging store is a private directory owned by the node's
// executor, beside the Git artifact store of #995 but with its own layout:
// one published directory per verified artifact, each holding the file and
// its record, so a candidate is never visible without the record that names
// and describes it. Records here are outside the Git head, checkout and
// ancestry formats of #995.
const (
	releaseArtifactCandidateKind   = "release-candidate"
	releaseArtifactPredecessorKind = "release-predecessor"
	releaseArtifactPredecessorName = "panewire"
	releaseArtifactRecordName      = "record.json"

	releaseAssetMaxBytes    = 64 << 20
	releaseManifestMaxBytes = 64 << 10
	releaseFetchTimeout     = 30 * time.Second
	releaseFetchRedirects   = 3
	releaseFetchAttempts    = 3
	releaseFetchBackoff     = 250 * time.Millisecond
	releaseStampTimeout     = 10 * time.Second
	releaseStampMaxBytes    = 512
)

var releaseDigestPattern = regexp.MustCompile(`^[0-9a-f]{64}$`)

// releaseArtifactStore is one private store. It remembers the pinned digests
// it has definitively refused for its own lifetime, so a refused digest is
// never fetched again from the same store. The store writes only beneath its
// root.
type releaseArtifactStore struct {
	root    string
	mu      sync.Mutex
	refused map[string]struct{}

	now        func() time.Time
	newAttempt func() string
	client     *http.Client

	maxAssetBytes    int64
	maxManifestBytes int64
	maxRedirects     int
	attempts         int
	retryDelay       time.Duration
	stampTimeout     time.Duration
	stampBytes       int64
	sleep            func(context.Context, time.Duration) error
	hooks            *releaseStageHooks
}

// releaseArtifactRecord is the typed record published with a staged file. It
// is not a Git artifact record; the fields describe only this release asset.
type releaseArtifactRecord struct {
	Kind     string    `json:"kind"`
	Tag      string    `json:"tag"`
	Platform string    `json:"platform,omitempty"`
	Digest   string    `json:"digest"`
	Asset    string    `json:"asset,omitempty"`
	Size     int64     `json:"size"`
	Origin   string    `json:"origin,omitempty"`
	Source   string    `json:"source,omitempty"`
	StagedAt time.Time `json:"staged_at"`
}

func openReleaseArtifactStore(root string, now func() time.Time) (*releaseArtifactStore, error) {
	if root == "" {
		return nil, errors.New("release artifact store: empty root")
	}
	if !filepath.IsAbs(root) {
		return nil, errors.New("release artifact store: root must be an absolute path")
	}
	if now == nil {
		now = time.Now
	}
	store := &releaseArtifactStore{
		root:             filepath.Clean(root),
		refused:          make(map[string]struct{}),
		now:              now,
		newAttempt:       func() string { return uuid.NewString() },
		maxAssetBytes:    releaseAssetMaxBytes,
		maxManifestBytes: releaseManifestMaxBytes,
		maxRedirects:     releaseFetchRedirects,
		attempts:         releaseFetchAttempts,
		retryDelay:       releaseFetchBackoff,
		stampTimeout:     releaseStampTimeout,
		stampBytes:       releaseStampMaxBytes,
		sleep:            sleepReleaseArtifact,
	}
	store.client = &http.Client{
		Timeout: releaseFetchTimeout,
		CheckRedirect: func(_ *http.Request, via []*http.Request) error {
			if len(via) > store.maxRedirects {
				return errReleaseArtifactRedirectLimit
			}
			return nil
		},
	}
	for _, dir := range []string{store.root, store.releaseDir(), store.candidatesDir(), store.predecessorDir(), store.tmpDir()} {
		if err := makePrivateArtifactDir(dir); err != nil {
			return nil, fmt.Errorf("release artifact store: %w", err)
		}
	}
	// A crash leaves its scratch directory behind, and a quarantined
	// replacement waits there for inspection. The store has one owner, so
	// every entry under release/tmp is stale when the store opens.
	entries, err := os.ReadDir(store.tmpDir())
	if err != nil {
		return nil, fmt.Errorf("release artifact store: %w", err)
	}
	for _, entry := range entries {
		if err := os.RemoveAll(filepath.Join(store.tmpDir(), entry.Name())); err != nil {
			return nil, fmt.Errorf("release artifact store: %w", err)
		}
	}
	return store, nil
}

func (s *releaseArtifactStore) releaseDir() string {
	return filepath.Join(s.root, "release")
}

func (s *releaseArtifactStore) candidatesDir() string {
	return filepath.Join(s.releaseDir(), "candidates")
}

func (s *releaseArtifactStore) candidateDir(digest string) string {
	return filepath.Join(s.candidatesDir(), digest)
}

func (s *releaseArtifactStore) predecessorDir() string {
	return filepath.Join(s.releaseDir(), "predecessor")
}

func (s *releaseArtifactStore) predecessorDigestDir(digest string) string {
	return filepath.Join(s.predecessorDir(), digest)
}

func (s *releaseArtifactStore) tmpDir() string {
	return filepath.Join(s.releaseDir(), "tmp")
}

// verifiedCandidate returns the complete record of an already staged
// candidate for the request, when its published directory still verifies.
func (s *releaseArtifactStore) verifiedCandidate(req releaseStageRequest, asset string) (releaseArtifactRecord, bool) {
	dir := s.candidateDir(req.Digest)
	var record releaseArtifactRecord
	if !readReleaseArtifactRecord(dir, &record) {
		return releaseArtifactRecord{}, false
	}
	if record.Kind != releaseArtifactCandidateKind || record.Tag != req.Tag || record.Platform != req.Platform ||
		record.Digest != req.Digest || record.Asset != asset || record.Origin != req.Origin || record.Size <= 0 {
		return releaseArtifactRecord{}, false
	}
	if err := verifyReleaseArtifactFile(filepath.Join(dir, asset), record); err != nil {
		return releaseArtifactRecord{}, false
	}
	return record, true
}

// verifiedPredecessor returns the complete record of an already staged copy
// of the source executable.
func (s *releaseArtifactStore) verifiedPredecessor(source, digest string) (releaseArtifactRecord, bool) {
	dir := s.predecessorDigestDir(digest)
	var record releaseArtifactRecord
	if !readReleaseArtifactRecord(dir, &record) {
		return releaseArtifactRecord{}, false
	}
	if record.Kind != releaseArtifactPredecessorKind || record.Digest != digest || record.Source != source || record.Size <= 0 {
		return releaseArtifactRecord{}, false
	}
	if err := verifyReleaseArtifactFile(filepath.Join(dir, releaseArtifactPredecessorName), record); err != nil {
		return releaseArtifactRecord{}, false
	}
	return record, true
}

func readReleaseArtifactRecord(dir string, record *releaseArtifactRecord) bool {
	raw, err := os.ReadFile(filepath.Join(dir, releaseArtifactRecordName))
	if err != nil || len(raw) > 4096 {
		return false
	}
	return json.Unmarshal(raw, record) == nil
}

// verifyReleaseArtifactFile checks a published file against its record: it is
// a regular private file, its size matches and its bytes still hash to the
// recorded digest.
func verifyReleaseArtifactFile(name string, record releaseArtifactRecord) error {
	info, err := os.Lstat(name)
	if err != nil {
		return err
	}
	if !info.Mode().IsRegular() {
		return errors.New("release artifact is not a regular file")
	}
	if info.Mode().Perm() != 0700 {
		return fmt.Errorf("release artifact mode is %v, not 0700", info.Mode().Perm())
	}
	if info.Size() != record.Size {
		return fmt.Errorf("release artifact size is %d, record says %d", info.Size(), record.Size)
	}
	digest, err := releaseArtifactFileDigest(name)
	if err != nil {
		return err
	}
	if digest != record.Digest {
		return fmt.Errorf("release artifact digest is %s, record says %s", digest, record.Digest)
	}
	return nil
}

func releaseArtifactFileDigest(name string) (string, error) {
	file, err := os.Open(name)
	if err != nil {
		return "", err
	}
	hash := sha256.New()
	if _, err := io.Copy(hash, file); err != nil {
		_ = file.Close()
		return "", err
	}
	if err := file.Close(); err != nil {
		return "", err
	}
	return hex.EncodeToString(hash.Sum(nil)), nil
}

// releaseArtifactOriginURL joins a validated origin, tag and asset name into
// the exact tagged URL. The tag and name are already canonical, so the result
// stays under the configured origin.
func releaseArtifactOriginURL(origin, tag, name string) (string, error) {
	if origin == "" {
		return "", refuseReleaseArtifact("release origin is not configured")
	}
	base := strings.TrimRight(origin, "/")
	parsed, err := url.Parse(base)
	if err != nil || parsed.Scheme != "http" && parsed.Scheme != "https" || parsed.Host == "" {
		return "", refuseReleaseArtifact("release origin %q is not an HTTP origin", origin)
	}
	if parsed.User != nil || parsed.RawQuery != "" || parsed.Fragment != "" {
		return "", refuseReleaseArtifact("release origin %q carries credentials or a query", origin)
	}
	return base + "/" + tag + "/" + name, nil
}
