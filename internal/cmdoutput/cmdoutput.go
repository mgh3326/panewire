// Package cmdoutput runs a child process and hands back all of its output.
//
// The rule: everything the child wrote before it exited is in the answer,
// however long this process waited for CPU and whether or not a helper still
// holds the descriptors, and Run never waits for such a helper.
//
// Given a buffer, os/exec copies a pipe into it on a goroutine of this
// process, and Cmd.WaitDelay closes that pipe when the goroutine is late: a
// starved process then loses output of a child that exited 0 (hk 10179). The
// child writes to files instead, which nobody has to drain.
package cmdoutput

import (
	"errors"
	"fmt"
	"os"
	"os/exec"

	"golang.org/x/sys/unix"
)

// Run runs cmd and returns what it wrote to stdout and stderr. cmd.Stdout and
// cmd.Stderr must be unset. A nil error means both outputs are whole. An
// *exec.ExitError carries stderr in its Stderr field, as Cmd.Output's does but
// uncut.
//
// cmd.WaitDelay still bounds the copy of a cmd.Stdin that is not an *os.File.
// A child that exits 0 while that copy is stuck is a success.
func Run(cmd *exec.Cmd) (stdout, stderr []byte, err error) {
	if cmd.Stdout != nil || cmd.Stderr != nil {
		return nil, nil, errors.New("cmdoutput: Stdout or Stderr already set")
	}
	outFile, err := capture()
	if err != nil {
		return nil, nil, fmt.Errorf("cmdoutput: stdout file: %w", err)
	}
	defer outFile.Close()
	errFile, err := capture()
	if err != nil {
		return nil, nil, fmt.Errorf("cmdoutput: stderr file: %w", err)
	}
	defer errFile.Close()
	cmd.Stdout, cmd.Stderr = outFile, errFile

	err = cmd.Run()
	// Only the stdin copy is left to be late.
	if errors.Is(err, exec.ErrWaitDelay) && cmd.ProcessState != nil && cmd.ProcessState.Success() {
		err = nil
	}
	stdout, outErr := readBack(outFile)
	stderr, stderrErr := readBack(errFile)
	var exit *exec.ExitError
	if errors.As(err, &exit) && len(exit.Stderr) == 0 {
		exit.Stderr = stderr
	}
	// The child's own failure comes first, unwrapped.
	if err == nil {
		err = errors.Join(outErr, stderrErr)
	}
	return stdout, stderr, err
}

// capture returns an empty mode-0600 file that no longer has a name, so none
// is left behind however the run ends.
func capture() (*os.File, error) {
	f, err := os.CreateTemp("", "panewire-cmd-*")
	if err != nil {
		return nil, err
	}
	if err := os.Remove(f.Name()); err != nil {
		_ = f.Close()
		return nil, err
	}
	// Appending writes never land on top of earlier ones, even after a child
	// reopened the file through /dev/stderr and moved its end.
	if _, err := unix.FcntlInt(f.Fd(), unix.F_SETFL, unix.O_APPEND); err != nil {
		_ = f.Close()
		return nil, err
	}
	return f, nil
}

// readBack reads what f holds now. It reads by position, because a helper that
// still holds the file shares its offset, and stops at the size seen here, so
// a helper that keeps writing cannot keep it reading.
func readBack(f *os.File) ([]byte, error) {
	info, err := f.Stat()
	if err != nil {
		return nil, fmt.Errorf("cmdoutput: read back: %w", err)
	}
	data := make([]byte, info.Size())
	if _, err := f.ReadAt(data, 0); err != nil {
		return nil, fmt.Errorf("cmdoutput: read back: %w", err)
	}
	return data, nil
}
