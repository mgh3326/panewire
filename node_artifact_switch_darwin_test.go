package panewire

import (
	"bytes"
	"errors"
	"os"
	"path/filepath"
	"testing"
)

func TestArtifactRecoveryAfterVersionExchange(t *testing.T) {
	f := newArtifactFixture(t)
	f.write(f.origin, "install.sh", "echo target > \"$PANEWIRE_ARTIFACT_OUTPUT_DIR/installed\"\n")
	intent := f.prepareSwitch(f.commit("target"))
	f.saveIntent(intent)
	a := f.artifact()
	journal, err := os.ReadFile(a.intentPath)
	if err != nil {
		t.Fatal(err)
	}

	interrupted := errors.New("interrupted after artifact version exchange")
	a.afterVersionExchange = func() { panic(interrupted) }
	func() {
		defer func() {
			if got := recover(); got != interrupted {
				t.Fatalf("switch interruption = %v, want %v", got, interrupted)
			}
		}()
		if err := a.switchArtifactVersion(intent, intent.Previous, intent.Target); err != nil {
			t.Fatal(err)
		}
	}()

	displaced := f.clone + ".panewire-" + intent.Attempt
	if target, err := os.Readlink(displaced); err != nil || target != a.version(intent.Previous) {
		t.Fatalf("displaced link = %q, %v", target, err)
	}
	if head := a.installedHead(); head != intent.Target {
		t.Fatalf("installed head after exchange = %q, want %q", head, intent.Target)
	}
	if data, err := os.ReadFile(a.intentPath); err != nil || !bytes.Equal(data, journal) {
		t.Fatalf("prepared journal changed during exchange: %v", err)
	}

	restarted := f.restarted()
	restarted.recoverArtifactInstalls(t.Context())
	reports := restarted.artifactReports()
	if len(reports) != 1 || reports[0].State != "recovered" || reports[0].InstalledHead != intent.Target ||
		a.installedHead() != intent.Target || a.hasArtifactIntent() {
		t.Fatalf("recovery reports = %+v, head = %q, journal pending = %v", reports, a.installedHead(), a.hasArtifactIntent())
	}
	if _, err := os.Lstat(displaced); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("displaced link remains: %v", err)
	}
	output := filepath.Join(a.store, "attempts", intent.Attempt, "target", "installed")
	if data, err := os.ReadFile(output); err != nil || string(data) != "target\n" {
		t.Fatalf("target hook output = %q, %v", data, err)
	}
}
