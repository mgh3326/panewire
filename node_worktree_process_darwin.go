package panewire

import (
	"context"
	"errors"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"time"
)

const nodeWorktreeLsofLimit = 32 << 20

type nodeProcessCommand func(context.Context, int64, string, ...string) (string, int, error)

func nodeScanWorktreeProcesses(ctx context.Context, tree string) (bool, bool) {
	return nodeScanLsofWorktree(ctx, runNodeProcessCommand, os.Geteuid(), tree)
}

func runNodeProcessCommand(ctx context.Context, limit int64, binary string, args ...string) (string, int, error) {
	out := &releaseLimitedBuffer{limit: limit}
	cmd := exec.CommandContext(ctx, binary, args...)
	cmd.Dir = "/"
	cmd.Env = append(cmd.Environ(), "LC_ALL=C")
	cmd.Stdout = out
	cmd.WaitDelay = 100 * time.Millisecond
	if err := cmd.Start(); err != nil {
		return "", 0, err
	}
	err := cmd.Wait()
	if out.overflow {
		err = errors.New("process command output exceeds bound")
	}
	return string(out.buf), cmd.Process.Pid, err
}

func nodeScanLsofWorktree(ctx context.Context, run nodeProcessCommand, uid int, tree string) (bool, bool) {
	// lsof's escapes are ambiguous for some literal names (for example ^A).
	// A negative comparison on such a worktree cannot prove absence.
	if releaseLsofTextName(tree) != "n"+tree || strings.Contains(tree, "^") {
		return false, false
	}
	before, excluded, ok := nodeListPsWorktreeProcesses(ctx, run, uid)
	if !ok {
		return false, false
	}
	out, scanner, err := run(ctx, nodeWorktreeLsofLimit, "/usr/sbin/lsof",
		"-nP", "-w", "-u", strconv.Itoa(uid), "-F0pfn")
	if err != nil || len(out) > nodeWorktreeLsofLimit {
		return false, false
	}
	read, inUse, ok := nodeParseWorktreeLsof(ctx, out, before, excluded, scanner, tree)
	if !ok || inUse {
		return inUse, ok
	}
	if len(read) == len(before) {
		return false, true
	}
	// A process omitted by lsof might just have exited between the reads.
	after, _, ok := nodeListPsWorktreeProcesses(ctx, run, uid)
	if !ok {
		return false, false
	}
	for pid := range before {
		if after[pid] && !read[pid] {
			return false, false
		}
	}
	return false, true
}

func nodeListPsWorktreeProcesses(ctx context.Context, run nodeProcessCommand, uid int) (eligible, excluded map[int]bool, ok bool) {
	out, scanner, err := run(ctx, nodeWorktreeLsofLimit, "/bin/ps", "-axo", "pid=,uid=,state=")
	if err != nil || out == "" {
		return nil, nil, false
	}
	eligible, excluded = make(map[int]bool), make(map[int]bool)
	for line := range strings.SplitSeq(strings.TrimSuffix(out, "\n"), "\n") {
		fields := strings.Fields(line)
		if len(fields) != 3 {
			return nil, nil, false
		}
		pid, pidErr := strconv.Atoi(fields[0])
		effectiveUID, uidErr := strconv.Atoi(fields[1])
		if pidErr != nil || pid < 0 || uidErr != nil || effectiveUID < 0 {
			return nil, nil, false
		}
		if pid > 0 && pid != scanner && effectiveUID == uid && !strings.HasPrefix(fields[2], "Z") {
			eligible[pid] = true
		} else {
			excluded[pid] = true
		}
	}
	return eligible, excluded, true
}

// lsof terminates each field with a NUL and each process/file set with a
// newline. The requested fields are PID, descriptor and optional name.
func nodeParseWorktreeLsof(ctx context.Context, out string, before, excluded map[int]bool, scanner int, tree string) (map[int]bool, bool, bool) {
	read := make(map[int]bool)
	pid := 0
	inUse := false
	for out != "" {
		if ctx.Err() != nil {
			return nil, false, false
		}
		record, rest, found := strings.Cut(out, "\x00\n")
		if !found {
			return nil, false, false
		}
		out = rest
		field, name, hasName := strings.Cut(record, "\x00")
		switch {
		case strings.HasPrefix(field, "p") && !hasName:
			var err error
			pid, err = strconv.Atoi(strings.TrimPrefix(field, "p"))
			if err != nil || pid <= 0 {
				return nil, false, false
			}
		case strings.HasPrefix(field, "f") && len(field) > 1 && pid > 0:
			if hasName && (!strings.HasPrefix(name, "n") || strings.ContainsRune(name, 0)) {
				return nil, false, false
			}
			if pid == scanner || excluded[pid] {
				continue
			}
			file := strings.TrimPrefix(name, "n")
			if !strings.HasPrefix(file, "/") {
				continue
			}
			fd := strings.TrimPrefix(field, "f")
			descriptor, err := strconv.Atoi(fd)
			isOpenFile := fd == "fp." || err == nil && descriptor >= 0
			if fd == "cwd" && before[pid] {
				read[pid] = true
			}
			// A process may have started after ps. lsof selected this UID,
			// so a matching path still counts even without a ps row.
			if (fd == "cwd" || fd == "txt" || isOpenFile) && nodeProcessPathInWorktree(file, tree) {
				inUse = true
			}
		default:
			return nil, false, false
		}
	}
	return read, inUse, true
}
