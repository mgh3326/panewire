package fleet

import (
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestArtifactInstallConfig(t *testing.T) {
	dir := t.TempDir()
	file := filepath.Join(dir, "hosts.toml")
	t.Setenv("FLEET_HOSTS_CONFIG", file)
	write := func(text string) {
		t.Helper()
		if err := os.WriteFile(file, []byte(text), 0600); err != nil {
			t.Fatal(err)
		}
	}
	write("")
	if len(LocalArtifactInstalls()) != 0 {
		t.Fatal("undeclared installer")
	}
	write("[local.artifacts.rstack]\ndir = '~/.agents/rstack'\n[artifacts.rstack]\nhold = true\n")
	spec := LocalArtifactInstalls()["rstack"]
	if spec.Dir != expand("~/.agents/rstack") || spec.Ref != "refs/heads/main" || spec.PostInstall != "sh install.sh" || spec.Timeout != 300*time.Second {
		t.Fatalf("defaults: %+v", spec)
	}
	if holds, err := ArtifactInstallHolds(); err != nil || !holds["rstack"] {
		t.Fatalf("holds: %v, %v", holds, err)
	}
	for _, invalid := range []string{
		"[local.artifacts.rstack]\ndir = 'relative'\n",
		"[local.artifacts.rstack]\ndir = '/tmp/rstack'\nref = '--upload-pack'\n",
		"[local.artifacts.rstack]\ndir = '/tmp/rstack'\ntimeout = 0\n",
		"[artifacts.rstack]\nhold = 'true'\n",
	} {
		write(invalid)
		if _, err := LoadConfig(file); err == nil {
			t.Fatalf("accepted %q", invalid)
		}
	}
}
