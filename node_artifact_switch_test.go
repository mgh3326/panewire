//go:build darwin || linux

package panewire

import (
	"bytes"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"syscall"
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
	if _, err := os.Lstat(a.version(target)); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("young sibling deferral exported the new target: %v", err)
	}
	if head := a.displacedArtifactHead(); head != f.previous {
		t.Fatalf("deferral reclaimed displaced head: %q", head)
	}
	intent := artifactInstallIntent{Attempt: "typed-deferral"}
	if _, err := a.storeGit(t.Context(), "fetch", "--no-tags", "origin", a.spec.Ref); err != nil {
		t.Fatal(err)
	}
	if err := a.exportArtifactVersion(t.Context(), target, intent.Attempt); err != nil {
		t.Fatal(err)
	}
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

func TestArtifactExchangeUnsupportedFallsBackToRenameOver(t *testing.T) {
	for _, errno := range []syscall.Errno{syscall.EINVAL, syscall.ENOSYS, syscall.ENOTSUP} {
		t.Run(errno.Error(), func(t *testing.T) {
			f := newArtifactFixture(t)
			now := time.Now()
			a := f.artifact()
			a.now = func() time.Time { return now }
			f.write(f.origin, "release", "target")
			target := f.commit("target")
			a.exchangeVersionLinks = func(_, _ string) error { return errno }

			if r := f.install(target); r.State != "installed" || r.InstalledHead != target {
				t.Fatalf("fallback install: %+v", r)
			}
			if head := a.installedHead(); head != target {
				t.Fatalf("installed head = %q, want %q", head, target)
			}
			if link, err := os.Readlink(a.directory()); err != nil || link != a.version(target) {
				t.Fatalf("installed link = %q, %v; want %q", link, err, a.version(target))
			}
			if _, err := os.Lstat(a.directory() + ".prev"); !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("rename-over left a displaced sibling: %v", err)
			}
			data, err := os.ReadFile(a.artifactExchangePath())
			if err != nil {
				t.Fatal(err)
			}
			var exchange artifactLinkExchange
			if err := json.Unmarshal(data, &exchange); err != nil {
				t.Fatal(err)
			}
			if exchange.PendingHead != "" || !exchange.SwappedAt.Equal(now) {
				t.Fatalf("exchange record = %+v, want completed switch at %v", exchange, now)
			}
		})
	}
}

func TestArtifactExchangeOtherErrorReturned(t *testing.T) {
	f := newArtifactFixture(t)
	f.write(f.origin, "release", "target")
	intent := f.prepareSwitch(f.commit("target"))
	a := f.artifact()
	exchangeErr := errors.New("exchange rejected")
	a.exchangeVersionLinks = func(_, _ string) error { return exchangeErr }

	err := a.switchArtifactVersion(intent, intent.Previous, intent.Target)
	if !errors.Is(err, exchangeErr) {
		t.Fatalf("switch error = %v, want wrapping %v", err, exchangeErr)
	}
	var deferred *artifactSwitchDeferral
	if errors.As(err, &deferred) {
		t.Fatalf("switch error = %v, want a hard error", err)
	}
	if head := a.installedHead(); head != intent.Previous {
		t.Fatalf("installed head = %q, want %q", head, intent.Previous)
	}
}

func TestArtifactSiblingTargetMustBeDirectoryOrAbsent(t *testing.T) {
	t.Run("regular_file_occupied", func(t *testing.T) {
		f := newArtifactFixture(t)
		f.write(f.origin, "release", "target")
		target := f.commit("target")
		a := f.artifact()
		intent := f.prepareSwitch(target)
		if err := removeArtifactVersion(a.version(target)); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(a.version(target), []byte("occupied"), 0600); err != nil {
			t.Fatal(err)
		}
		if err := os.Symlink(a.version(target), f.clone+".prev"); err != nil {
			t.Fatal(err)
		}
		if r := f.install(target); r.State != "refused:busy" || r.InstalledHead != intent.Previous {
			t.Fatalf("regular file sibling: %+v", r)
		}
		if link, err := os.Readlink(f.clone + ".prev"); err != nil || link != a.version(target) {
			t.Fatalf("occupied sibling changed: %q, %v", link, err)
		}
	})
	t.Run("symlink_occupied", func(t *testing.T) {
		f := newArtifactFixture(t)
		f.write(f.origin, "release", "target")
		target := f.commit("target")
		a := f.artifact()
		intent := f.prepareSwitch(target)
		other := filepath.Join(a.store, "other-export")
		if err := os.Mkdir(other, 0700); err != nil {
			t.Fatal(err)
		}
		if err := removeArtifactVersion(a.version(target)); err != nil {
			t.Fatal(err)
		}
		if err := os.Symlink(other, a.version(target)); err != nil {
			t.Fatal(err)
		}
		if err := os.Symlink(a.version(target), f.clone+".prev"); err != nil {
			t.Fatal(err)
		}
		if r := f.install(target); r.State != "refused:busy" || r.InstalledHead != intent.Previous {
			t.Fatalf("symlink sibling target: %+v", r)
		}
	})
	t.Run("missing_target_accepted", func(t *testing.T) {
		f := newArtifactFixture(t)
		f.write(f.origin, "release", "target")
		target := f.commit("target")
		a := f.artifact()
		f.prepareSwitch(target)
		if err := removeArtifactVersion(a.version(target)); err != nil {
			t.Fatal(err)
		}
		if err := os.Symlink(a.version(target), f.clone+".prev"); err != nil {
			t.Fatal(err)
		}
		if r := f.install(target); r.State != "installed" || r.InstalledHead != target {
			t.Fatalf("dangling managed sibling: %+v", r)
		}
		if sibling := a.displacedArtifactHead(); sibling != f.previous {
			t.Fatalf("displaced head = %q, want %q", sibling, f.previous)
		}
	})
	t.Run("directory_target_accepted", func(t *testing.T) {
		f := newArtifactFixture(t)
		f.write(f.origin, "release", "target")
		target := f.commit("target")
		a := f.artifact()
		f.prepareSwitch(target)
		if err := os.Symlink(a.version(target), f.clone+".prev"); err != nil {
			t.Fatal(err)
		}
		if r := f.install(target); r.State != "installed" || r.InstalledHead != target {
			t.Fatalf("directory sibling target: %+v", r)
		}
		if sibling := a.displacedArtifactHead(); sibling != f.previous {
			t.Fatalf("displaced head = %q, want %q", sibling, f.previous)
		}
	})
}

func TestArtifactDeferredCleanupRetriesAfterRemovalFailure(t *testing.T) {
	f := newArtifactFixture(t)
	f.write(f.origin, "release", "target")
	target := f.commit("target")
	intent := f.prepareSwitch(target)
	intent.Attempt = "deferred-retry"
	a := f.artifact()
	output, err := a.makeArtifactOutputDir(intent, "target")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := a.makeArtifactOutputDir(intent, "rollback"); err != nil {
		t.Fatal(err)
	}
	blocker := filepath.Join(output, "blocker")
	if err := os.WriteFile(blocker, []byte("x"), 0600); err != nil {
		t.Fatal(err)
	}
	f.saveIntent(intent)

	a.cleanDeferredArtifactInstall(intent, artifactReport{Artifact: "rstack", InstalledHead: a.installedHead()})
	if !a.hasArtifactIntent() {
		t.Fatal("deferred cleanup cleared intent despite removal failure")
	}
	if info, err := os.Lstat(output); err != nil || !info.IsDir() {
		t.Fatalf("deferred output removed despite failure: %v", err)
	}
	if err := os.Remove(blocker); err != nil {
		t.Fatal(err)
	}

	f.client = f.restarted()
	f.client.recoverArtifactInstalls(t.Context())
	a = f.artifact()
	if a.hasArtifactIntent() {
		t.Fatal("recovery did not clear intent after removals succeeded")
	}
	attempt := filepath.Join(a.store, "attempts", intent.Attempt)
	for _, path := range []string{output, filepath.Join(attempt, "rollback"), attempt} {
		if _, err := os.Lstat(path); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("attempt path %q remains: %v", path, err)
		}
	}
	if entries, err := os.ReadDir(filepath.Join(a.store, "attempts")); err != nil || len(entries) != 0 {
		t.Fatalf("attempts directory entries = %v, %v", entries, err)
	}
}

func TestArtifactPreparedRecoveryRemovesAttemptDirectories(t *testing.T) {
	f := newArtifactFixture(t)
	f.write(f.origin, "release", "target")
	target := f.commit("target")
	intent := f.prepareSwitch(target)
	intent.Attempt = "prepared-recovery"
	a := f.artifact()
	output, err := a.makeArtifactOutputDir(intent, "target")
	if err != nil {
		t.Fatal(err)
	}
	rollback, err := a.makeArtifactOutputDir(intent, "rollback")
	if err != nil {
		t.Fatal(err)
	}
	f.saveIntent(intent)

	f.client = f.restarted()
	f.client.recoverArtifactInstalls(t.Context())
	a = f.artifact()
	if a.hasArtifactIntent() {
		t.Fatal("prepared recovery did not clear intent")
	}
	attempt := filepath.Join(a.store, "attempts", intent.Attempt)
	for _, path := range []string{output, rollback, attempt} {
		if _, err := os.Lstat(path); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("attempt path %q remains: %v", path, err)
		}
	}
	if entries, err := os.ReadDir(filepath.Join(a.store, "attempts")); err != nil || len(entries) != 0 {
		t.Fatalf("attempts directory entries = %v, %v", entries, err)
	}
	if head := a.installedHead(); head != intent.Previous {
		t.Fatalf("installed head = %q, want %q", head, intent.Previous)
	}
}

func TestArtifactSiblingCollisionDefersBeforeAdoption(t *testing.T) {
	f := newArtifactFixture(t)
	f.write(f.origin, "release", "target")
	target := f.commit("target")
	sibling := f.clone + ".prev"
	if err := os.WriteFile(sibling, []byte("operator data"), 0600); err != nil {
		t.Fatal(err)
	}
	if r := f.install(target); r.State != "refused:busy" || !f.artifact().legacyLayout() {
		t.Fatalf("collision moved legacy checkout or failed permanently: %+v", r)
	}
	if data, err := os.ReadFile(sibling); err != nil || string(data) != "operator data" {
		t.Fatalf("operator path changed: %q, %v", data, err)
	}
	if err := os.Remove(sibling); err != nil {
		t.Fatal(err)
	}
	if r := f.install(target); r.State != "installed" {
		t.Fatalf("retry after collision cleared: %+v", r)
	}
}

func TestArtifactDanglingManagedSiblingCanBeRestaged(t *testing.T) {
	f := newArtifactFixture(t)
	f.write(f.origin, "release", "target")
	intent := f.prepareSwitch(f.commit("target"))
	a := f.artifact()
	if err := os.Symlink(a.version(strings.Repeat("0", 40)), f.clone+".prev"); err != nil {
		t.Fatal(err)
	}
	if r := f.install(intent.Target); r.State != "installed" || a.displacedArtifactHead() != intent.Previous {
		t.Fatalf("reinstall with dangling managed sibling: %+v", r)
	}
}
