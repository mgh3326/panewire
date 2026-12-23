package fleet

import (
	"os"
	"path/filepath"
	"testing"
)

// ExecRunner reads its child's output from files (hk 10179): a pipe copied by
// this process loses output when the process gets no CPU.

func TestCommandOutputExecRunnerGivesTheChildFiles(t *testing.T) {
	r := ExecRunner{}.Run(t.Context(), Command{Name: "sh", Args: []string{"-c", `if test -f /dev/fd/1 && test -f /dev/fd/2; then echo regular; else echo pipe; fi`}})
	if r.Code != 0 || r.Out != "regular\n" || r.Err != "" {
		t.Fatalf("result: %+v", r)
	}
}

func TestCommandOutputExecRunnerFailsWithoutATemporaryDirectory(t *testing.T) {
	// Every temporary directory is made before TMPDIR moves.
	dir := t.TempDir()
	marker := filepath.Join(dir, "started")
	t.Setenv("TMPDIR", filepath.Join(dir, "missing"))
	r := ExecRunner{}.Run(t.Context(), Command{Name: "sh", Args: []string{"-c", `: > "$1"`, "sh", marker}})
	if r.Code == 0 || r.Err == "" {
		t.Fatalf("result: %+v", r)
	}
	if _, err := os.Stat(marker); !os.IsNotExist(err) {
		t.Fatalf("the child started: %v", err)
	}
}

func TestCommandOutputExecRunnerReadsDirtyAndClean(t *testing.T) {
	repo := newDonePRRepo(t)
	status := func() Result {
		return ExecRunner{}.Run(t.Context(), Command{Name: "git", Args: []string{"-C", repo.cwd, "status", "--porcelain"}})
	}
	if r := status(); r.Code != 0 || r.Out != "" {
		t.Fatalf("clean checkout: %+v", r)
	}
	repo.dirty(t)
	if r := status(); r.Code != 0 || r.Out != " M work.txt\n" {
		t.Fatalf("dirty checkout: %+v", r)
	}
}
