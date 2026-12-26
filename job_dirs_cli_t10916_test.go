package panewire

import (
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// hk 10916: `panewire job-dirs` reaches the fleet app and is listed in the
// top-level help. Usage is checked before anything on the host is read.
func TestJobDirsCommandRouting(t *testing.T) {
	t.Setenv("FLEET_HOSTS_CONFIG", filepath.Join(t.TempDir(), "absent.toml"))
	t.Setenv("PANEWIRE_POLICY", "")
	for _, args := range [][]string{{"job-dirs", "--help"}, {"job-dirs", "dispose", "--help"}} {
		if code := RunCLI(args, CLIConfig{}); code != ExitOK {
			t.Errorf("%v exit=%d", args, code)
		}
	}
	for _, args := range [][]string{{"job-dirs"}, {"job-dirs", "dispose"}, {"job-dirs", "dispose", "--lane", "l", "--job", "j", "--note", "n", "--apply"}} {
		if code := RunCLI(args, CLIConfig{}); code != ExitUsage {
			t.Errorf("%v exit=%d, want usage", args, code)
		}
	}
	reader, writer, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	previous := os.Stdout
	os.Stdout = writer
	code := RunCLI([]string{"--help"}, CLIConfig{})
	_ = writer.Close()
	os.Stdout = previous
	output, err := io.ReadAll(reader)
	_ = reader.Close()
	if err != nil {
		t.Fatal(err)
	}
	if code != ExitOK || !strings.Contains(string(output), " job-dirs, ") {
		t.Fatalf("help exit=%d lacks job-dirs:\n%s", code, output)
	}
}
