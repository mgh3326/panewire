package panewire

import (
	"bytes"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestArtifactNewTargetDefersUntilDisplacedLinkAges(t *testing.T) {
	f := newArtifactFixture(t)
	now := time.Now()
	f.artifact().now = func() time.Time { return now }
	f.write(f.origin, "release", "first")
	first := f.commit("first rollout")
	if r := f.install(first); r.State != "installed" {
		t.Fatalf("first install: %+v", r)
	}
	f.write(f.origin, "release", "second")
	target := f.commit("second rollout")
	a := f.artifact()
	now = now.Add(artifactDisplacedLinkMinAge - time.Nanosecond)
	if r := f.install(target); r.State != "refused:busy" || r.InstalledHead != first || a.hasArtifactIntent() {
		t.Fatalf("young displaced link: %+v, pending=%v", r, a.hasArtifactIntent())
	}
	if head := a.displacedArtifactHead(); head != f.previous {
		t.Fatalf("deferral reclaimed displaced head: %q", head)
	}
	intent := artifactInstallIntent{Attempt: "typed-deferral"}
	var deferral *artifactSwitchDeferral
	if err := a.switchArtifactVersion(intent, first, target); !errors.As(err, &deferral) || !deferral.retryAt.Equal(now.Add(time.Nanosecond)) {
		t.Fatalf("switch error = %v, want deferral to the age boundary", err)
	}
	now = now.Add(time.Nanosecond)
	if r := f.install(target); r.State != "installed" || r.InstalledHead != target {
		t.Fatalf("retry at age boundary: %+v", r)
	}
	if head := a.displacedArtifactHead(); head != first {
		t.Fatalf("displaced head after retry = %q, want %q", head, first)
	}
}

func TestArtifactRecoveryAcrossSiblingExchange(t *testing.T) {
	for _, stage := range []string{"staged", "repointed", "pending_exchange", "exchanged"} {
		t.Run(stage, func(t *testing.T) {
			f := newArtifactFixture(t)
			now := time.Now()
			a := f.artifact()
			a.now = func() time.Time { return now }
			f.write(f.origin, "release", "first")
			first := f.commit("first rollout")
			if r := f.install(first); r.State != "installed" {
				t.Fatalf("first install: %+v", r)
			}
			now = now.Add(artifactDisplacedLinkMinAge)
			f.write(f.origin, "install.sh", "echo target > \"$PANEWIRE_ARTIFACT_OUTPUT_DIR/installed\"\n")
			target := f.commit("target rollout")
			if _, err := a.storeGit(t.Context(), "fetch", "--no-tags", "origin", a.spec.Ref); err != nil {
				t.Fatal(err)
			}
			intent := artifactInstallIntent{
				Attempt: "interrupted-switch", Checkout: a.directory(), Ref: a.spec.Ref, Artifact: "rstack",
				Previous: first, Target: target, Phase: artifactPrepared,
			}
			if err := a.exportArtifactVersion(t.Context(), target, intent.Attempt); err != nil {
				t.Fatal(err)
			}
			f.saveIntent(intent)
			journal, err := os.ReadFile(a.intentPath)
			if err != nil {
				t.Fatal(err)
			}

			interrupted := errors.New("interrupted artifact switch")
			hook := func() { panic(interrupted) }
			switch stage {
			case "staged":
				a.beforeSiblingReplace = hook
			case "repointed":
				a.afterSiblingReplace = hook
			case "pending_exchange":
				a.beforeVersionExchange = hook
			case "exchanged":
				a.afterVersionExchange = hook
			}
			func() {
				defer func() {
					if got := recover(); got != interrupted {
						t.Fatalf("switch interruption = %v, want %v", got, interrupted)
					}
				}()
				if err := a.switchArtifactVersion(intent, first, target); err != nil {
					t.Fatal(err)
				}
			}()
			if data, err := os.ReadFile(a.intentPath); err != nil || !bytes.Equal(data, journal) {
				t.Fatalf("prepared journal changed during exchange: %v", err)
			}
			wantPublic, wantSibling := first, target
			if stage == "staged" {
				wantSibling = f.previous
			}
			if stage == "exchanged" {
				wantPublic, wantSibling = target, first
			}
			if live, sibling := a.installedHead(), a.displacedArtifactHead(); live != wantPublic || sibling != wantSibling {
				t.Fatalf("at interruption live=%q sibling=%q, want %q %q", live, sibling, wantPublic, wantSibling)
			}

			f.client = f.restarted()
			f.artifact().now = func() time.Time { return now }
			f.client.recoverArtifactInstalls(t.Context())
			if head := a.installedHead(); head != wantPublic || a.hasArtifactIntent() {
				t.Fatalf("recovery head=%q pending=%v", head, a.hasArtifactIntent())
			}
			if _, err := os.Lstat(f.clone + ".panewire-" + intent.Attempt); !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("staged link remains: %v", err)
			}
			if stage != "exchanged" {
				if r := f.install(target); r.State != "installed" || r.InstalledHead != target {
					t.Fatalf("retry after recovery: %+v", r)
				}
				return
			}
			reports := f.client.artifactReports()
			if len(reports) != 1 || reports[0].State != "recovered" || reports[0].InstalledHead != target {
				t.Fatalf("recovery reports = %+v", reports)
			}
			output := filepath.Join(a.store, "attempts", intent.Attempt, "target", "installed")
			if data, err := os.ReadFile(output); err != nil || string(data) != "target\n" {
				t.Fatalf("target hook output = %q, %v", data, err)
			}
			f.write(f.origin, "release", "following crash")
			if r := f.install(f.commit("next target")); r.State != "refused:busy" || a.displacedArtifactHead() != first {
				t.Fatalf("recovery did not protect the displaced link: %+v", r)
			}
		})
	}
}
