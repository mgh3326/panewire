package panewire

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"
)

const releaseArtifactTestTag = "v1.2.3"

// releaseArtifactTestStore opens a fresh private store with a fixed clock and
// no backoff, so tests run deterministically and quickly.
func releaseArtifactTestStore(t *testing.T) (*releaseArtifactStore, string) {
	t.Helper()
	root := filepath.Join(t.TempDir(), "release-store")
	return releaseArtifactTestStoreAt(t, root), root
}

func releaseArtifactTestStoreAt(t *testing.T, root string) *releaseArtifactStore {
	t.Helper()
	store, err := openReleaseArtifactStore(root, func() time.Time {
		return time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	})
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	store.retryDelay = 0
	return store
}

// releaseArtifactTestScript is the controlled candidate executable: it prints
// its version stamp like `panewire version` does.
func releaseArtifactTestScript(stamp string) []byte {
	return []byte("#!/bin/sh\necho '" + stamp + "'\n")
}

func releaseArtifactTestDigest(body []byte) string {
	sum := sha256.Sum256(body)
	return hex.EncodeToString(sum[:])
}

func releaseArtifactTestManifestLine(asset string, body []byte) string {
	return releaseArtifactTestDigest(body) + "  " + asset + "\n"
}

// releaseArtifactTestFixture serves one tagged release from a local origin.
type releaseArtifactTestFixture struct {
	t        *testing.T
	server   *httptest.Server
	tag      string
	asset    string
	body     []byte
	manifest string

	assetStatus    int
	manifestStatus int
	delay          time.Duration
	redirects      int
	failFirst      int

	mu            sync.Mutex
	assetRequests int
	totalRequests int
}

func newReleaseArtifactTestFixture(t *testing.T, tag string, body []byte) *releaseArtifactTestFixture {
	t.Helper()
	asset, err := ReleaseAssetName(tag, releaseHostPlatform())
	if err != nil {
		t.Fatalf("asset name: %v", err)
	}
	fixture := &releaseArtifactTestFixture{
		t:        t,
		tag:      tag,
		asset:    asset,
		body:     body,
		manifest: releaseArtifactTestManifestLine(asset, body),
	}
	fixture.server = httptest.NewServer(http.HandlerFunc(fixture.serve))
	t.Cleanup(fixture.server.Close)
	return fixture
}

func (f *releaseArtifactTestFixture) origin() string {
	return f.server.URL
}

func (f *releaseArtifactTestFixture) requestCounts() (asset, total int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.assetRequests, f.totalRequests
}

func (f *releaseArtifactTestFixture) serve(w http.ResponseWriter, r *http.Request) {
	f.mu.Lock()
	f.totalRequests++
	f.mu.Unlock()
	if f.delay > 0 {
		select {
		case <-time.After(f.delay):
		case <-r.Context().Done():
			return
		}
	}
	switch {
	case r.URL.Path == "/"+f.tag+"/SHA256SUMS":
		f.writeBody(w, f.manifestStatus, []byte(f.manifest))
	case r.URL.Path == "/"+f.tag+"/"+f.asset:
		f.mu.Lock()
		f.assetRequests++
		attempt := f.assetRequests
		f.mu.Unlock()
		if f.redirects > 0 && attempt <= f.redirects {
			http.Redirect(w, r, r.URL.Path, http.StatusFound)
			return
		}
		if attempt <= f.failFirst {
			f.writeBody(w, http.StatusServiceUnavailable, nil)
			return
		}
		f.writeBody(w, f.assetStatus, f.body)
	default:
		http.NotFound(w, r)
	}
}

func (f *releaseArtifactTestFixture) writeBody(w http.ResponseWriter, status int, body []byte) {
	if status == 0 {
		status = http.StatusOK
	}
	w.WriteHeader(status)
	_, _ = w.Write(body)
}

func (f *releaseArtifactTestFixture) request() releaseStageRequest {
	return releaseStageRequest{
		Tag:      f.tag,
		Platform: releaseHostPlatform(),
		Digest:   releaseArtifactTestDigest(f.body),
		Origin:   f.origin(),
	}
}

// snapshotReleaseArtifactTree records every entry under root, so a test can
// assert a store is byte-identical.
func snapshotReleaseArtifactTree(t *testing.T, root string) map[string]string {
	t.Helper()
	snapshot := make(map[string]string)
	err := filepath.WalkDir(root, func(path string, entry fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		rel, err := filepath.Rel(root, path)
		if err != nil {
			return err
		}
		info, err := entry.Info()
		if err != nil {
			return err
		}
		if entry.IsDir() {
			snapshot[rel] = "dir:" + info.Mode().Perm().String()
			return nil
		}
		raw, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		snapshot[rel] = fmt.Sprintf("file:%v:%d:%s", info.Mode().Perm(), len(raw), releaseArtifactTestDigest(raw))
		return nil
	})
	if err != nil {
		t.Fatalf("snapshot store: %v", err)
	}
	return snapshot
}

// releaseArtifactTestCandidateVisible reports whether the published candidate
// exists, and fails if it exists without a record that verifies it.
func releaseArtifactTestCandidateVisible(t *testing.T, store *releaseArtifactStore, digest, asset string) bool {
	t.Helper()
	path := filepath.Join(store.candidateDir(digest), asset)
	if _, err := os.Lstat(path); errors.Is(err, fs.ErrNotExist) {
		return false
	} else if err != nil {
		t.Fatalf("stat candidate: %v", err)
	}
	raw, err := os.ReadFile(filepath.Join(store.candidateDir(digest), releaseArtifactRecordName))
	if err != nil {
		t.Fatalf("candidate is visible without its record: %v", err)
	}
	var record releaseArtifactRecord
	if err := json.Unmarshal(raw, &record); err != nil {
		t.Fatalf("candidate record: %v", err)
	}
	if record.Kind != releaseArtifactCandidateKind || record.Digest != digest || record.Asset != asset {
		t.Fatalf("candidate record does not describe the candidate: %+v", record)
	}
	if err := verifyReleaseArtifactFile(path, record); err != nil {
		t.Fatalf("visible candidate does not verify: %v", err)
	}
	info, err := os.Lstat(path)
	if err != nil {
		t.Fatal(err)
	}
	if info.Mode().Perm() != 0700 {
		t.Fatalf("candidate mode = %v, want 0700", info.Mode().Perm())
	}
	return true
}

func TestReleaseArtifactAssetNames(t *testing.T) {
	want := map[string]string{
		"darwin/amd64": "panewire_v1.2.3_darwin_amd64",
		"darwin/arm64": "panewire_v1.2.3_darwin_arm64",
		"linux/amd64":  "panewire_v1.2.3_linux_amd64",
		"linux/arm64":  "panewire_v1.2.3_linux_arm64",
	}
	for platform, name := range want {
		got, err := ReleaseAssetName("v1.2.3", platform)
		if err != nil || got != name {
			t.Errorf("ReleaseAssetName(v1.2.3, %s) = %q, %v; want %q", platform, got, err, name)
		}
	}
	for _, tag := range []string{"v0.0.0", "v10.20.30"} {
		name, err := ReleaseAssetName(tag, "linux/arm64")
		if err != nil || name != "panewire_"+tag+"_linux_arm64" {
			t.Errorf("ReleaseAssetName(%s) = %q, %v", tag, name, err)
		}
	}

	refusals := []struct{ tag, platform string }{
		{"", "linux/arm64"},
		{"v1.2", "linux/arm64"},
		{"1.2.3", "linux/arm64"},
		{"v01.2.3", "linux/arm64"},
		{"v1.02.3", "linux/arm64"},
		{"v1.2.3-rc.1", "linux/arm64"},
		{"v1.2.3-beta", "linux/arm64"},
		{"v1.2.3+build", "linux/arm64"},
		{"v1.2.3/../../etc", "linux/arm64"},
		{"v1.2.3/", "linux/arm64"},
		{"../v1.2.3", "linux/arm64"},
		{"v1.2.3", ""},
		{"v1.2.3", "windows/amd64"},
		{"v1.2.3", "darwin/386"},
		{"v1.2.3", "darwin/arm64/extra"},
	}
	for _, refusal := range refusals {
		if name, err := ReleaseAssetName(refusal.tag, refusal.platform); err == nil || name != "" {
			t.Errorf("ReleaseAssetName(%q, %q) = %q, %v; want refusal", refusal.tag, refusal.platform, name, err)
		}
	}
}

func TestReleaseArtifactStageRefusals(t *testing.T) {
	script := releaseArtifactTestScript(releaseArtifactTestTag)
	other := releaseArtifactTestScript("v9.9.9")
	foreignPlatform := releaseArtifactTestForeignPlatform(t)
	foreignAsset, err := ReleaseAssetName(releaseArtifactTestTag, foreignPlatform)
	if err != nil {
		t.Fatal(err)
	}
	cases := []struct {
		name   string
		reason string
		digest func(f *releaseArtifactTestFixture) string
		setup  func(f *releaseArtifactTestFixture, store *releaseArtifactStore)
	}{
		{
			name:   "duplicate manifest entry",
			reason: "duplicate",
			setup: func(f *releaseArtifactTestFixture, _ *releaseArtifactStore) {
				f.manifest += releaseArtifactTestManifestLine(f.asset, f.body)
			},
		},
		{
			name:   "missing manifest entry",
			reason: "no entry",
			setup: func(f *releaseArtifactTestFixture, _ *releaseArtifactStore) {
				f.manifest = releaseArtifactTestManifestLine(foreignAsset, script)
			},
		},
		{
			name:   "bytes do not match manifest",
			reason: "hash",
			digest: func(f *releaseArtifactTestFixture) string { return releaseArtifactTestDigest(other) },
			setup: func(f *releaseArtifactTestFixture, _ *releaseArtifactStore) {
				f.manifest = releaseArtifactTestManifestLine(f.asset, other)
			},
		},
		{
			name:   "manifest digest differs from pinned digest",
			reason: "differs from pinned",
			digest: func(f *releaseArtifactTestFixture) string { return releaseArtifactTestDigest(other) },
		},
		{
			name:   "version stamp differs from tag",
			reason: "version stamp",
			digest: func(f *releaseArtifactTestFixture) string { return releaseArtifactTestDigest(other) },
			setup: func(f *releaseArtifactTestFixture, _ *releaseArtifactStore) {
				f.body = other
				f.manifest = releaseArtifactTestManifestLine(f.asset, other)
			},
		},
		{
			name:   "body over the size bound",
			reason: "exceeds",
			setup: func(_ *releaseArtifactTestFixture, store *releaseArtifactStore) {
				store.maxAssetBytes = int64(len(script) - 1)
			},
		},
		{
			name:   "more redirects than the bound",
			reason: "redirects",
			setup: func(f *releaseArtifactTestFixture, _ *releaseArtifactStore) {
				f.redirects = releaseFetchRedirects + 1
			},
		},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			store, root := releaseArtifactTestStore(t)
			fixture := newReleaseArtifactTestFixture(t, releaseArtifactTestTag, script)
			if testCase.setup != nil {
				testCase.setup(fixture, store)
			}
			request := fixture.request()
			if testCase.digest != nil {
				request.Digest = testCase.digest(fixture)
			}
			before := snapshotReleaseArtifactTree(t, root)

			_, err := store.stageReleaseCandidate(context.Background(), request)
			var refusal *releaseArtifactRefusal
			if !errors.As(err, &refusal) {
				t.Fatalf("stage error = %v, want a typed refusal", err)
			}
			if !strings.Contains(refusal.Error(), testCase.reason) {
				t.Errorf("refusal %q does not mention %q", refusal.Error(), testCase.reason)
			}
			if after := snapshotReleaseArtifactTree(t, root); !reflect.DeepEqual(before, after) {
				t.Errorf("refusal changed the store:\nbefore %v\nafter  %v", before, after)
			}
			if releaseArtifactTestCandidateVisible(t, store, request.Digest, fixture.asset) {
				t.Error("refused request published a candidate")
			}
		})
	}
}

func TestReleaseArtifactStageDefersTransientFailures(t *testing.T) {
	script := releaseArtifactTestScript(releaseArtifactTestTag)

	t.Run("timeout", func(t *testing.T) {
		store, root := releaseArtifactTestStore(t)
		store.client.Timeout = 50 * time.Millisecond
		store.attempts = 2
		fixture := newReleaseArtifactTestFixture(t, releaseArtifactTestTag, script)
		fixture.delay = 500 * time.Millisecond
		before := snapshotReleaseArtifactTree(t, root)

		_, err := store.stageReleaseCandidate(context.Background(), fixture.request())
		var deferral *releaseArtifactDeferral
		if !errors.As(err, &deferral) {
			t.Fatalf("stage error = %v, want a typed deferral", err)
		}
		if _, total := fixture.requestCounts(); total != 2 {
			t.Errorf("requests = %d, want the 2 bounded attempts", total)
		}
		if after := snapshotReleaseArtifactTree(t, root); !reflect.DeepEqual(before, after) {
			t.Errorf("deferral changed the store")
		}
	})

	t.Run("server error retried within the bound", func(t *testing.T) {
		store, _ := releaseArtifactTestStore(t)
		store.attempts = 3
		fixture := newReleaseArtifactTestFixture(t, releaseArtifactTestTag, script)
		fixture.failFirst = 2

		record, err := store.stageReleaseCandidate(context.Background(), fixture.request())
		if err != nil {
			t.Fatalf("stage after bounded retries: %v", err)
		}
		if record.Digest != fixture.request().Digest {
			t.Errorf("record digest = %s, want %s", record.Digest, fixture.request().Digest)
		}
		if asset, total := fixture.requestCounts(); asset != 3 || total != 4 {
			t.Errorf("requests asset=%d total=%d, want 3 asset requests after 2 deferrals", asset, total)
		}
		if !releaseArtifactTestCandidateVisible(t, store, record.Digest, fixture.asset) {
			t.Error("staged candidate is not visible")
		}
	})

	t.Run("server error is a deferral", func(t *testing.T) {
		store, _ := releaseArtifactTestStore(t)
		store.attempts = 2
		fixture := newReleaseArtifactTestFixture(t, releaseArtifactTestTag, script)
		fixture.assetStatus = http.StatusBadGateway

		_, err := store.stageReleaseCandidate(context.Background(), fixture.request())
		var deferral *releaseArtifactDeferral
		if !errors.As(err, &deferral) {
			t.Fatalf("stage error = %v, want a typed deferral", err)
		}
		if asset, _ := fixture.requestCounts(); asset != 2 {
			t.Errorf("asset requests = %d, want the 2 bounded attempts", asset)
		}
	})
}

func TestReleaseArtifactStageRemembersDigestRefusal(t *testing.T) {
	script := releaseArtifactTestScript(releaseArtifactTestTag)
	other := releaseArtifactTestScript("v9.9.9")
	store, _ := releaseArtifactTestStore(t)
	fixture := newReleaseArtifactTestFixture(t, releaseArtifactTestTag, script)
	request := fixture.request()
	request.Digest = releaseArtifactTestDigest(other)

	_, err := store.stageReleaseCandidate(context.Background(), request)
	var refusal *releaseArtifactRefusal
	if !errors.As(err, &refusal) {
		t.Fatalf("first stage error = %v, want a refusal", err)
	}
	_, fetched := fixture.requestCounts()

	_, err = store.stageReleaseCandidate(context.Background(), request)
	if !errors.As(err, &refusal) {
		t.Fatalf("second stage error = %v, want the remembered refusal", err)
	}
	if _, again := fixture.requestCounts(); again != fetched {
		t.Errorf("second stage fetched %d more times, want 0", again-fetched)
	}
}

func TestReleaseArtifactStagePublishesVerifiedCandidate(t *testing.T) {
	script := releaseArtifactTestScript(releaseArtifactTestTag)
	store, _ := releaseArtifactTestStore(t)
	fixture := newReleaseArtifactTestFixture(t, releaseArtifactTestTag, script)
	request := fixture.request()

	record, err := store.stageReleaseCandidate(context.Background(), request)
	if err != nil {
		t.Fatalf("stage: %v", err)
	}
	if record.Kind != releaseArtifactCandidateKind || record.Tag != request.Tag || record.Platform != request.Platform ||
		record.Digest != request.Digest || record.Asset != fixture.asset || record.Origin != request.Origin ||
		record.Size != int64(len(script)) || record.StagedAt.IsZero() {
		t.Fatalf("record = %+v", record)
	}
	dir := store.candidateDir(request.Digest)
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	names := make([]string, 0, len(entries))
	for _, entry := range entries {
		names = append(names, entry.Name())
	}
	if len(names) != 2 || names[0] != fixture.asset && names[1] != fixture.asset {
		t.Fatalf("candidate directory entries = %v, want the asset and its record only", names)
	}
	if !releaseArtifactTestCandidateVisible(t, store, request.Digest, fixture.asset) {
		t.Fatal("candidate is not visible")
	}
	info, err := os.Stat(filepath.Join(dir, releaseArtifactRecordName))
	if err != nil {
		t.Fatal(err)
	}
	if info.Mode().Perm() != 0600 {
		t.Errorf("record mode = %v, want 0600", info.Mode().Perm())
	}
	got, err := os.ReadFile(filepath.Join(dir, fixture.asset))
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, script) {
		t.Error("published candidate bytes differ from the fetched asset")
	}

	_, before := fixture.requestCounts()
	again, err := store.stageReleaseCandidate(context.Background(), request)
	if err != nil {
		t.Fatalf("restage: %v", err)
	}
	if !reflect.DeepEqual(again, record) {
		t.Errorf("restaged record = %+v, want %+v", again, record)
	}
	if _, after := fixture.requestCounts(); after != before {
		t.Errorf("restage fetched %d more times, want 0", after-before)
	}
}

func TestReleaseArtifactStageRefusesUnconfiguredOrigin(t *testing.T) {
	store, root := releaseArtifactTestStore(t)
	before := snapshotReleaseArtifactTree(t, root)
	for _, request := range []releaseStageRequest{
		{Tag: releaseArtifactTestTag, Platform: releaseHostPlatform(), Digest: releaseArtifactTestDigest(nil)},
		{Tag: releaseArtifactTestTag, Platform: "windows/amd64", Digest: releaseArtifactTestDigest(nil), Origin: "https://example.invalid/releases"},
		{Tag: releaseArtifactTestTag, Platform: releaseHostPlatform(), Digest: "not-a-digest", Origin: "https://example.invalid/releases"},
	} {
		_, err := store.stageReleaseCandidate(context.Background(), request)
		var refusal *releaseArtifactRefusal
		if !errors.As(err, &refusal) {
			t.Errorf("stage(%+v) error = %v, want a refusal", request, err)
		}
	}
	if after := snapshotReleaseArtifactTree(t, root); !reflect.DeepEqual(before, after) {
		t.Error("refusals changed the store")
	}
}

func TestReleaseArtifactStageBoundaryKills(t *testing.T) {
	for _, boundary := range releaseStageBoundaries {
		t.Run(boundary, func(t *testing.T) {
			script := releaseArtifactTestScript(releaseArtifactTestTag)
			store, _ := releaseArtifactTestStore(t)
			fixture := newReleaseArtifactTestFixture(t, releaseArtifactTestTag, script)
			request := fixture.request()
			fired := false
			store.hooks = &releaseStageHooks{After: func(name string) error {
				if name != boundary {
					return nil
				}
				fired = true
				return errors.New("test kill")
			}}

			if _, err := store.stageReleaseCandidate(context.Background(), request); err == nil {
				t.Fatal("stage succeeded, want the test kill")
			}
			if !fired {
				t.Fatalf("boundary %q was never reached", boundary)
			}
			visible := releaseArtifactTestCandidateVisible(t, store, request.Digest, fixture.asset)
			if boundary == releaseBoundaryPublished && !visible {
				t.Error("kill after publish left no visible candidate")
			}
			if boundary != releaseBoundaryPublished && visible {
				t.Error("kill before publish left a visible candidate")
			}

			store.hooks = nil
			record, err := store.stageReleaseCandidate(context.Background(), request)
			if err != nil {
				t.Fatalf("restage after the kill: %v", err)
			}
			if record.Digest != request.Digest || !releaseArtifactTestCandidateVisible(t, store, record.Digest, fixture.asset) {
				t.Error("restage did not publish a verified candidate")
			}
		})
	}
}

func TestReleaseArtifactStageStampTransientFailureIsDeferral(t *testing.T) {
	t.Run("caller cancellation", func(t *testing.T) {
		store, _ := releaseArtifactTestStore(t)
		fixture := newReleaseArtifactTestFixture(t, releaseArtifactTestTag, releaseArtifactTestScript(releaseArtifactTestTag))
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		store.hooks = &releaseStageHooks{After: func(name string) error {
			if name == releaseBoundaryVerified {
				cancel()
			}
			return nil
		}}
		_, err := store.stageReleaseCandidate(ctx, fixture.request())
		var deferral *releaseArtifactDeferral
		if !errors.As(err, &deferral) {
			t.Fatalf("stage error = %v, want a typed deferral", err)
		}

		store.hooks = nil
		record, err := store.stageReleaseCandidate(context.Background(), fixture.request())
		if err != nil {
			t.Fatalf("stage after a cancelled stamp: %v", err)
		}
		if !releaseArtifactTestCandidateVisible(t, store, record.Digest, fixture.asset) {
			t.Error("stage after a cancelled stamp did not publish")
		}
	})

	t.Run("stamp timeout", func(t *testing.T) {
		store, _ := releaseArtifactTestStore(t)
		script := []byte("#!/bin/sh\nsleep 1\necho '" + releaseArtifactTestTag + "'\n")
		fixture := newReleaseArtifactTestFixture(t, releaseArtifactTestTag, script)
		store.stampTimeout = 20 * time.Millisecond
		_, err := store.stageReleaseCandidate(context.Background(), fixture.request())
		var deferral *releaseArtifactDeferral
		if !errors.As(err, &deferral) {
			t.Fatalf("stage error = %v, want a typed deferral", err)
		}

		store.stampTimeout = 5 * time.Second
		record, err := store.stageReleaseCandidate(context.Background(), fixture.request())
		if err != nil {
			t.Fatalf("stage after a stamp timeout: %v", err)
		}
		if !releaseArtifactTestCandidateVisible(t, store, record.Digest, fixture.asset) {
			t.Error("stage after a stamp timeout did not publish")
		}
	})
}

// releaseArtifactTestForeignPlatform returns a published stage platform that
// is not this host's.
func releaseArtifactTestForeignPlatform(t *testing.T) string {
	t.Helper()
	host := releaseHostPlatform()
	for _, platform := range releaseAssetTargets {
		if platform != host {
			return platform
		}
	}
	t.Fatalf("no published release target differs from host platform %s", host)
	return ""
}

func TestReleaseArtifactStageRefusesForeignPlatformBeforeFetch(t *testing.T) {
	script := releaseArtifactTestScript(releaseArtifactTestTag)
	store, root := releaseArtifactTestStore(t)
	fixture := newReleaseArtifactTestFixture(t, releaseArtifactTestTag, script)
	request := fixture.request()
	request.Platform = releaseArtifactTestForeignPlatform(t)
	before := snapshotReleaseArtifactTree(t, root)

	_, err := store.stageReleaseCandidate(context.Background(), request)
	var refusal *releaseArtifactRefusal
	if !errors.As(err, &refusal) {
		t.Fatalf("stage error = %v, want a typed refusal", err)
	}
	if !strings.Contains(refusal.Error(), "platform") {
		t.Errorf("refusal %q does not mention the platform", refusal.Error())
	}
	if asset, total := fixture.requestCounts(); asset != 0 || total != 0 {
		t.Errorf("requests asset=%d total=%d, want no fetch for a foreign platform", asset, total)
	}
	if after := snapshotReleaseArtifactTree(t, root); !reflect.DeepEqual(before, after) {
		t.Error("foreign platform refusal changed the store")
	}
	if releaseArtifactTestCandidateVisible(t, store, request.Digest, fixture.asset) {
		t.Error("foreign platform request published a candidate")
	}
}

func TestReleaseArtifactStageStampSignalDefers(t *testing.T) {
	marker := filepath.Join(t.TempDir(), "stamp-marker")
	script := []byte("#!/bin/sh\nif [ ! -e '" + marker + "' ]; then : > '" + marker + "'; kill -KILL $$; fi\necho '" + releaseArtifactTestTag + "'\n")
	store, _ := releaseArtifactTestStore(t)
	fixture := newReleaseArtifactTestFixture(t, releaseArtifactTestTag, script)
	request := fixture.request()

	_, err := store.stageReleaseCandidate(context.Background(), request)
	var deferral *releaseArtifactDeferral
	if !errors.As(err, &deferral) {
		t.Fatalf("stage error = %v, want a typed deferral", err)
	}
	if _, refused := store.refused[request.Digest]; refused {
		t.Fatal("signal-killed stamp remembered the digest as refused")
	}
	_, fetched := fixture.requestCounts()

	record, err := store.stageReleaseCandidate(context.Background(), request)
	if err != nil {
		t.Fatalf("stage after a signal-killed stamp: %v", err)
	}
	if _, again := fixture.requestCounts(); again <= fetched {
		t.Errorf("stage after a signal-killed stamp fetched %d times, want a new fetch", again-fetched)
	}
	if !releaseArtifactTestCandidateVisible(t, store, record.Digest, fixture.asset) {
		t.Error("stage after a signal-killed stamp did not publish")
	}
}

func TestReleaseArtifactStageStampExitStatusRefuses(t *testing.T) {
	script := []byte("#!/bin/sh\nexit 3\n")
	store, _ := releaseArtifactTestStore(t)
	fixture := newReleaseArtifactTestFixture(t, releaseArtifactTestTag, script)

	_, err := store.stageReleaseCandidate(context.Background(), fixture.request())
	var refusal *releaseArtifactRefusal
	if !errors.As(err, &refusal) {
		t.Fatalf("stage error = %v, want a typed refusal", err)
	}
	if !strings.Contains(refusal.Error(), "exited 3") {
		t.Errorf("refusal %q does not mention exit status 3", refusal.Error())
	}
}

func TestReleaseArtifactStageStampUnsupportedExecRefuses(t *testing.T) {
	script := []byte("this fixture is not an executable format\n")
	store, _ := releaseArtifactTestStore(t)
	fixture := newReleaseArtifactTestFixture(t, releaseArtifactTestTag, script)

	_, err := store.stageReleaseCandidate(context.Background(), fixture.request())
	var refusal *releaseArtifactRefusal
	if !errors.As(err, &refusal) {
		t.Fatalf("stage error = %v, want a typed refusal", err)
	}
	if !strings.Contains(refusal.Error(), "execute") {
		t.Errorf("refusal %q does not mention execution", refusal.Error())
	}
}

func TestReleaseArtifactStageStampOutputOverflowRefuses(t *testing.T) {
	script := []byte("#!/bin/sh\nwhile :; do echo xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx; done\n")
	store, _ := releaseArtifactTestStore(t)
	fixture := newReleaseArtifactTestFixture(t, releaseArtifactTestTag, script)

	_, err := store.stageReleaseCandidate(context.Background(), fixture.request())
	var refusal *releaseArtifactRefusal
	if !errors.As(err, &refusal) {
		t.Fatalf("stage error = %v, want a typed refusal", err)
	}
	if !strings.Contains(refusal.Error(), "exceeds") {
		t.Errorf("refusal %q does not mention the output bound", refusal.Error())
	}
	if _, refused := store.refused[fixture.request().Digest]; !refused {
		t.Error("overflowing stamp did not remember the digest as refused")
	}
}

func TestReleaseArtifactStoreSweepsStaleScratch(t *testing.T) {
	root := filepath.Join(t.TempDir(), "release-store")
	store, err := openReleaseArtifactStore(root, nil)
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	stale := filepath.Join(store.tmpDir(), "crashed-attempt")
	if err := os.MkdirAll(stale, 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(stale, "candidate"), []byte("leaked"), 0700); err != nil {
		t.Fatal(err)
	}

	reopened, err := openReleaseArtifactStore(root, nil)
	if err != nil {
		t.Fatalf("reopen store: %v", err)
	}
	entries, err := os.ReadDir(reopened.tmpDir())
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 0 {
		t.Fatalf("stale scratch survived the store open: %v", entries)
	}
}

func TestReleaseArtifactStageHealsUnverifiedCandidate(t *testing.T) {
	script := releaseArtifactTestScript(releaseArtifactTestTag)
	for _, damage := range []string{"candidate bytes", "record"} {
		t.Run(damage, func(t *testing.T) {
			store, _ := releaseArtifactTestStore(t)
			fixture := newReleaseArtifactTestFixture(t, releaseArtifactTestTag, script)
			request := fixture.request()
			record, err := store.stageReleaseCandidate(context.Background(), request)
			if err != nil {
				t.Fatalf("first stage: %v", err)
			}
			dir := store.candidateDir(record.Digest)
			damaged := filepath.Join(dir, fixture.asset)
			if damage == "record" {
				damaged = filepath.Join(dir, releaseArtifactRecordName)
			}
			if err := os.WriteFile(damaged, []byte("corrupt"), 0600); err != nil {
				t.Fatal(err)
			}

			healed, err := store.stageReleaseCandidate(context.Background(), request)
			if err != nil {
				t.Fatalf("stage over a corrupt candidate: %v", err)
			}
			if healed.Digest != record.Digest || !releaseArtifactTestCandidateVisible(t, store, healed.Digest, fixture.asset) {
				t.Fatal("store did not heal the corrupt candidate")
			}
			published, err := os.ReadFile(filepath.Join(dir, fixture.asset))
			if err != nil {
				t.Fatal(err)
			}
			if !bytes.Equal(published, script) {
				t.Error("healed candidate bytes differ from the verified asset")
			}
			entries, err := os.ReadDir(store.tmpDir())
			if err != nil {
				t.Fatal(err)
			}
			quarantined := 0
			for _, entry := range entries {
				if strings.HasPrefix(entry.Name(), "quarantine-") {
					quarantined++
				}
			}
			if quarantined != 1 {
				t.Errorf("quarantined directories = %d, want 1", quarantined)
			}
		})
	}
}

func TestReleaseArtifactStageServesStagedCandidateAfterDigestRefusal(t *testing.T) {
	store, _ := releaseArtifactTestStore(t)
	script := releaseArtifactTestScript("v1.0.0")
	staged := newReleaseArtifactTestFixture(t, "v1.0.0", script)
	record, err := store.stageReleaseCandidate(context.Background(), staged.request())
	if err != nil {
		t.Fatalf("stage v1.0.0: %v", err)
	}
	_, before := staged.requestCounts()

	// A newer release that still pins the old digest refuses and remembers it.
	newer := newReleaseArtifactTestFixture(t, "v1.1.0", releaseArtifactTestScript("v1.1.0"))
	request := newer.request()
	request.Digest = record.Digest
	_, err = store.stageReleaseCandidate(context.Background(), request)
	var refusal *releaseArtifactRefusal
	if !errors.As(err, &refusal) {
		t.Fatalf("newer tag error = %v, want a refusal", err)
	}

	// The already staged candidate is still served from the store, and no
	// fetch happens for it.
	served, err := store.stageReleaseCandidate(context.Background(), staged.request())
	if err != nil {
		t.Fatalf("restage v1.0.0 after the refusal: %v", err)
	}
	if served.Digest != record.Digest {
		t.Errorf("served digest = %s, want %s", served.Digest, record.Digest)
	}
	if _, after := staged.requestCounts(); after != before {
		t.Errorf("serving the staged candidate fetched %d more times, want 0", after-before)
	}
}
