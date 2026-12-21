package panewire

import (
	"context"
	"flag"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
	"time"
)

const releaseDecisionFixtureChildFlag = "release-decision-fixture-child"

var releaseDecisionFixtureChild = flag.Bool(releaseDecisionFixtureChildFlag, false,
	"run the release decision fixture as a child process")

func releaseDecisionCoverDir() string {
	if testing.CoverMode() == "" {
		return ""
	}
	coverDir := flag.Lookup("test.gocoverdir")
	if coverDir == nil {
		return ""
	}
	return coverDir.Value.String()
}

// runReleaseDecisionInChild keeps the selector and the running executable on
// the same pathname throughout the test, with a fresh store for each child.
func runReleaseDecisionInChild(t *testing.T) bool {
	t.Helper()
	if *releaseDecisionFixtureChild {
		return false
	}
	root := filepath.Join(t.TempDir(), "release-store")
	if err := os.Mkdir(root, 0700); err != nil {
		t.Fatal(err)
	}
	incumbent := filepath.Join(root, "incumbent")
	copyReleaseTestExecutable(t, incumbent)
	pattern := strings.Split(t.Name(), "/")
	for i, name := range pattern {
		pattern[i] = "^" + regexp.QuoteMeta(name) + "$"
	}
	args := []string{
		"-test.run=" + strings.Join(pattern, "/"),
		"-" + releaseDecisionFixtureChildFlag,
	}
	if coverDir := releaseDecisionCoverDir(); coverDir != "" {
		args = append(args, "-test.gocoverdir="+coverDir)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
	defer cancel()
	cmd := exec.CommandContext(ctx, incumbent, args...)
	cmd.WaitDelay = time.Second
	if output, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("release decision fixture: %v\n%s", err, output)
	}
	return true
}

func currentReleaseDecisionFixture(t *testing.T) (*releaseArtifactStore, *HubClient, ActivationPermit) {
	t.Helper()
	if !*releaseDecisionFixtureChild {
		t.Fatal("release decision tests require runReleaseDecisionInChild")
	}
	self, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	// The parent copies this executable into the fixture store root, so the
	// child derives its store beside itself instead of trusting inherited env.
	root := filepath.Dir(self)
	store := releaseArtifactTestStoreAt(t, root)
	if err := os.Symlink("incumbent", filepath.Join(root, releaseHostSelector)); err != nil {
		t.Fatal(err)
	}
	grant := testReleaseActivationPermit("machine-a", "attempt-a")
	grant.Order.Platform = releaseHostPlatform()
	client := &HubClient{machineID: grant.Order.Machine, version: grant.Incumbent, now: store.now}
	return store, client, grant
}

func TestReleaseDecisionCurrentRequiresRunningDigest(t *testing.T) {
	if runReleaseDecisionInChild(t) {
		return
	}
	store, client, grant := currentReleaseDecisionFixture(t)
	grant.Order.Release = grant.Incumbent
	digest, _, err := releaseExecutableDigest(t.Context(), filepath.Join(store.root, "incumbent"))
	if err != nil {
		t.Fatal(err)
	}
	grant.Order.Digest = digest
	client.prepareRelease(t.Context(), nodeReleaseEnrollment{Store: store.root}, grant)
	assertReleaseDecision(t, store, grant, "node.release.current")
}

func TestReleaseDecisionMissingIntentRequiresProvenIncumbent(t *testing.T) {
	if runReleaseDecisionInChild(t) {
		return
	}
	store, client, grant := currentReleaseDecisionFixture(t)
	client.version = grant.Order.Release
	result := client.closeUnstartedRelease(t.Context(), store, grant)
	if result.Receipt.Sealed || result.Receipt.Event != "node.release.recovery_blocked" {
		t.Fatalf("missing intent with changed process = %+v", result)
	}
	client.version = grant.Incumbent
	result = client.closeUnstartedRelease(t.Context(), store, grant)
	if !result.Receipt.Sealed || result.Receipt.Event != "node.release.deferred" {
		t.Fatalf("missing intent with proven incumbent = %+v", result)
	}
}

func TestReleaseDecisionUnavailableOriginDefers(t *testing.T) {
	if runReleaseDecisionInChild(t) {
		return
	}
	store, client, grant := currentReleaseDecisionFixture(t)
	origin := newReleaseArtifactTestFixture(t, grant.Order.Release, releaseArtifactTestScript(grant.Order.Release))
	origin.manifestStatus = 503
	grant.Order.Digest = origin.request().Digest
	client.prepareRelease(t.Context(), nodeReleaseEnrollment{Store: store.root, Origin: origin.origin()}, grant)
	assertReleaseDecision(t, store, grant, "node.release.deferred")
}

func TestReleasePrepareDefersUnavailableIncumbentRead(t *testing.T) {
	if runReleaseDecisionInChild(t) {
		return
	}
	store, client, grant := currentReleaseDecisionFixture(t)
	grant.Order.Release = grant.Incumbent
	digest, _, err := releaseExecutableDigest(t.Context(), filepath.Join(store.root, "incumbent"))
	if err != nil {
		t.Fatal(err)
	}
	grant.Order.Digest = digest
	selector := filepath.Join(store.root, releaseHostSelector)
	if err := os.Remove(selector); err != nil {
		t.Fatal(err)
	}
	// Readlink fails while the private outcome directory is writable.
	if err := os.WriteFile(selector, []byte("incumbent"), 0600); err != nil {
		t.Fatal(err)
	}
	client.prepareRelease(t.Context(), nodeReleaseEnrollment{Store: store.root}, grant)
	if err := os.Remove(selector); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink("incumbent", selector); err != nil {
		t.Fatal(err)
	}
	assertReleaseDecision(t, store, grant, "node.release.deferred")
	grant.Order.Attempt = "attempt-after-repair"
	client.prepareRelease(t.Context(), nodeReleaseEnrollment{Store: store.root}, grant)
	assertReleaseDecision(t, store, grant, "node.release.current")
}

func TestReleaseDecisionIneligibleDigestRefusedAndNeverRetried(t *testing.T) {
	if runReleaseDecisionInChild(t) {
		return
	}
	store, client, grant := currentReleaseDecisionFixture(t)
	origin := newReleaseArtifactTestFixture(t, grant.Order.Release, releaseArtifactTestScript(grant.Order.Release))
	grant.Order.Digest = origin.request().Digest
	origin.manifest = strings.Repeat(releaseArtifactTestManifestLine(origin.asset, origin.body), 2)
	config := nodeReleaseEnrollment{Store: store.root, Origin: origin.origin()}
	client.prepareRelease(t.Context(), config, grant)
	assertReleaseDecision(t, store, grant, "node.release.refused")
	_, requests := origin.requestCounts()
	if requests == 0 {
		t.Fatal("candidate was never inspected")
	}
	grant.Order.Attempt = "attempt-b"
	client.prepareRelease(t.Context(), config, grant)
	assertReleaseDecision(t, store, grant, "node.release.refused")
	if _, after := origin.requestCounts(); after != requests {
		t.Fatalf("definitively failed digest fetched again: earlier=%d now=%d", requests, after)
	}
}

func assertReleaseDecision(t *testing.T, store *releaseArtifactStore, grant ActivationPermit, event string) {
	t.Helper()
	result, err := loadReleaseOutcome(store, grant)
	if err != nil || result == nil || result.Receipt.Event != event || !result.Receipt.Sealed {
		t.Fatalf("release action=%+v error=%v, want sealed %s", result, err, event)
	}
	target, err := activeReleaseExecutable(store.root)
	if err != nil || target != "incumbent" {
		t.Fatalf("selector changed after %s: %q %v", event, target, err)
	}
}

func TestReleaseBaselineFailureDefersOnlyTransientErrors(t *testing.T) {
	for _, tc := range []struct {
		err  error
		kind string
	}{
		{context.DeadlineExceeded, "node.release.deferred"},
		{errReleaseServiceProfile, "node.release.refused"},
	} {
		store, intent := prepareReleaseStagedFixture(t)
		client := &HubClient{machineID: intent.Grant.Order.Machine}
		client.completeReleasePreparation(t.Context(), store, intent, func(context.Context, []releaseServiceTarget, string) ([]releaseServiceProcess, error) {
			return nil, tc.err
		})
		assertReleaseDecision(t, store, intent.Grant, tc.kind)
	}
}

func prepareReleaseStagedFixture(t *testing.T) (*releaseArtifactStore, releaseHostIntent) {
	t.Helper()
	store, root := releaseArtifactTestStore(t)
	fixture := newReleaseArtifactTestFixture(t, releaseArtifactTestTag, releaseArtifactTestScript(releaseArtifactTestTag))
	req := fixture.request()
	candidate, err := store.stageReleaseCandidate(t.Context(), req)
	if err != nil {
		t.Fatal(err)
	}
	old := filepath.Join(root, "incumbent")
	if err := os.WriteFile(old, releaseArtifactTestScript("v1.2.2"), 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink("incumbent", filepath.Join(root, releaseHostSelector)); err != nil {
		t.Fatal(err)
	}
	predecessor, err := store.stageReleasePredecessor(t.Context(), old)
	if err != nil {
		t.Fatal(err)
	}
	permit := testReleaseActivationPermit("node-a", "attempt-a")
	permit.Order.Release, permit.Order.Platform, permit.Order.Digest = candidate.Tag, candidate.Platform, candidate.Digest
	permit.Incumbent = "v1.2.2"
	intent := releaseHostIntent{
		Grant: permit, Phase: releaseStaged, PreviousLink: "incumbent",
		PreviousTag: "v1.2.2", Predecessor: predecessor, Candidate: candidate,
	}
	if err := store.writeHostIntent(intent); err != nil {
		t.Fatal(err)
	}
	return store, intent
}
