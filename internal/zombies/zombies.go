// Package zombies counts the defunct children of a process: children that
// exited and were never waited on. A long-running daemon that leaks them runs
// the host out of process slots (hk 7992).
package zombies

import (
	"bytes"
	"os/exec"
	"strconv"
)

// Children is the number of defunct children of parent. It reads only each
// process's state and parent id, never a command line.
func Children(parent int) (int, error) {
	return children(parent)
}

// countPS parses `ps -A -o stat= -o ppid=` output: one "<stat> <ppid>" row per
// process, where a defunct process's stat begins with Z.
func countPS(out []byte, parent int) int {
	n := 0
	for _, line := range bytes.Split(out, []byte{'\n'}) {
		fields := bytes.Fields(line)
		if len(fields) != 2 || fields[0][0] != 'Z' {
			continue
		}
		if ppid, err := strconv.Atoi(string(fields[1])); err == nil && ppid == parent {
			n++
		}
	}
	return n
}

func childrenPS(parent int) (int, error) {
	out, err := exec.Command("ps", "-A", "-o", "stat=", "-o", "ppid=").Output()
	if err != nil {
		return 0, err
	}
	return countPS(out, parent), nil
}
