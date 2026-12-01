package panewire

import (
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"

	"golang.org/x/sys/unix"
)

func TestReleaseVnodePathRejectsFIFOWithoutWriter(t *testing.T) {
	const fixture = "PANEWIRE_TEST_RELEASE_VNODE_FIFO"
	if fifo := os.Getenv(fixture); fifo != "" {
		if path, err := darwinReleaseVnodePath(fifo); err == nil {
			t.Fatalf("FIFO was accepted as an executable path: %q", path)
		}
		return
	}
	fifo := filepath.Join(t.TempDir(), "incumbent")
	if err := unix.Mkfifo(fifo, 0600); err != nil {
		t.Fatal(err)
	}
	self, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	// A child process makes a blocked open killable when the deadline expires.
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, self, "-test.run=^"+t.Name()+"$")
	cmd.Env = append(cmd.Environ(), fixture+"="+fifo)
	out, err := cmd.CombinedOutput()
	if ctx.Err() == context.DeadlineExceeded {
		t.Fatal("Darwin executable path lookup blocked on a FIFO with no writer")
	}
	if err != nil {
		t.Fatalf("FIFO path fixture: %v\n%s", err, out)
	}
}
