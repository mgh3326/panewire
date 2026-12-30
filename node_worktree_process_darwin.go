package panewire

import (
	"context"
	"errors"
	"os"
	"os/exec"
	"strconv"
	"strings"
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
	cmd.WaitDelay = boundedOutputWaitDelay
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
	before, ps, ok := nodeListPsWorktreeProcesses(ctx, run, uid)
	if !ok {
		return false, false
	}
	out, scanner, err := run(ctx, nodeWorktreeLsofLimit, "/usr/sbin/lsof",
		"-nP", "-w", "-u", strconv.Itoa(uid), "-F0pfn")
	if err != nil || len(out) > nodeWorktreeLsofLimit {
		return false, false
	}
	reads, inUse, ok := nodeParseWorktreeLsof(ctx, out, ps, scanner, tree)
	if !ok || inUse {
		return inUse, ok
	}
	for pid := range before {
		if _, seen := reads[pid]; !seen {
			reads[pid] = nodeLsofProcessRead{}
		}
	}
	for pid, read := range reads {
		if read.cwd && !read.failed {
			delete(reads, pid)
		}
	}
	if len(reads) == 0 {
		return false, true
	}
	// A missing or failed read may belong to a process that just exited.
	after, _, ok := nodeListPsWorktreeProcesses(ctx, run, uid)
	if !ok {
		return false, false
	}
	for pid := range reads {
		if after[pid] {
			return false, false
		}
	}
	return false, true
}

func nodeListPsWorktreeProcesses(ctx context.Context, run nodeProcessCommand, uid int) (map[int]bool, int, bool) {
	out, scanner, err := run(ctx, nodeWorktreeLsofLimit, "/bin/ps", "-axo", "pid=,uid=,state=")
	if err != nil || out == "" {
		return nil, 0, false
	}
	eligible := make(map[int]bool)
	for line := range strings.SplitSeq(strings.TrimSuffix(out, "\n"), "\n") {
		fields := strings.Fields(line)
		if len(fields) != 3 {
			return nil, 0, false
		}
		pid, pidErr := strconv.Atoi(fields[0])
		effectiveUID, uidErr := strconv.Atoi(fields[1])
		if pidErr != nil || pid < 0 || uidErr != nil || effectiveUID < 0 {
			return nil, 0, false
		}
		if pid > 0 && pid != scanner && effectiveUID == uid && !strings.HasPrefix(fields[2], "Z") {
			eligible[pid] = true
		}
	}
	return eligible, scanner, true
}

type nodeLsofProcessRead struct {
	cwd    bool
	failed bool
}

// lsof terminates each field with a NUL and each process/file set with a
// newline. The requested fields are PID, descriptor and optional name.
func nodeParseWorktreeLsof(ctx context.Context, out string, ps, scanner int, tree string) (map[int]nodeLsofProcessRead, bool, bool) {
	pin, _ := ctx.Value(nodeWorktreePinKey{}).(string)
	reads := make(map[int]nodeLsofProcessRead)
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
			if pid != ps && pid != scanner {
				reads[pid] = nodeLsofProcessRead{}
			}
		case strings.HasPrefix(field, "f") && len(field) > 1 && pid > 0:
			if hasName && (!strings.HasPrefix(name, "n") || strings.ContainsRune(name, 0)) {
				return nil, false, false
			}
			if pid == ps || pid == scanner {
				continue
			}
			fd := strings.TrimSpace(strings.TrimPrefix(field, "f"))
			if pin != "" && fd == pin && pid == os.Getpid() {
				continue
			}
			file := strings.TrimPrefix(name, "n")
			absolute := strings.HasPrefix(file, "/")
			read := reads[pid]
			read.cwd = read.cwd || fd == "cwd" && absolute
			// lsof can report these failures in the name field and still
			// exit successfully. A closed or revoked descriptor holds no file.
			kind, problem, hasProblem := strings.Cut(file, ": ")
			lookupFailed := hasProblem && (kind == "vnode" || kind == "socket") && problem != "FD unavailable"
			threadOrText := fd == "twd" || fd == "txt"
			read.failed = read.failed || fd == "err" || threadOrText && !absolute ||
				file == "no more information" || lookupFailed
			reads[pid] = read

			descriptor, err := strconv.Atoi(fd)
			isOpenFile := fd == "fp." || err == nil && descriptor >= 0
			// Trust lsof's effective-UID selection for paths. A process
			// might have started or changed UID since the ps snapshot.
			if absolute && (fd == "cwd" || threadOrText || isOpenFile) && nodeProcessPathInWorktree(file, tree) {
				inUse = true
			}
		default:
			return nil, false, false
		}
	}
	return reads, inUse, true
}
