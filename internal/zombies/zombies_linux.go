package zombies

import (
	"bytes"
	"os"
	"strconv"
)

// children scans /proc, which needs no fork: the host this guards is the one
// that cannot fork.
func children(parent int) (int, error) {
	entries, err := os.ReadDir("/proc")
	if err != nil {
		return childrenPS(parent)
	}
	n := 0
	for _, entry := range entries {
		if _, err := strconv.Atoi(entry.Name()); err != nil {
			continue
		}
		stat, err := os.ReadFile("/proc/" + entry.Name() + "/stat")
		if err != nil {
			continue // the process exited while the scan ran
		}
		if state, ppid, ok := parseProcStat(stat); ok && state == 'Z' && ppid == parent {
			n++
		}
	}
	return n, nil
}

// parseProcStat reads the state and parent id from a /proc/<pid>/stat line,
// "pid (comm) S ppid ...". comm may hold spaces and parentheses, so the fields
// start after the last ')'.
func parseProcStat(stat []byte) (state byte, ppid int, ok bool) {
	end := bytes.LastIndexByte(stat, ')')
	if end < 0 {
		return 0, 0, false
	}
	fields := bytes.Fields(stat[end+1:])
	if len(fields) < 2 || len(fields[0]) != 1 {
		return 0, 0, false
	}
	ppid, err := strconv.Atoi(string(fields[1]))
	return fields[0][0], ppid, err == nil
}
