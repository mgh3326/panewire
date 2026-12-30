package panewire

import (
	"context"
	"errors"
	"io/fs"
	"os"
	"path"
	"strconv"
	"strings"
	"syscall"
)

func nodeScanWorktreeProcesses(ctx context.Context, tree string) (bool, bool) {
	// Reading procfs starts no subprocess and does not change the node's cwd.
	return nodeScanProcWorktree(ctx, os.DirFS("/proc"), os.Geteuid(), tree)
}

func nodeScanProcWorktree(ctx context.Context, proc fs.FS, uid int, tree string) (bool, bool) {
	entries, err := fs.ReadDir(proc, ".")
	if err != nil {
		return false, false
	}
	complete := true
	for _, entry := range entries {
		if ctx.Err() != nil {
			return false, false
		}
		if pid, err := strconv.Atoi(entry.Name()); err != nil || pid <= 0 {
			continue
		}
		inUse, read := nodeReadProcWorktree(ctx, proc, entry.Name(), uid, tree)
		if inUse {
			return true, true
		}
		complete = complete && read
	}
	return false, complete
}

// A process with no userspace resources, or a process of another effective
// UID, needs no link reads. The directory owner changes for non-dumpable
// processes, so status is the source of the effective UID.
func nodeProcWorktreeCandidate(proc fs.FS, dir string, uid int) (candidate bool, parentPID string, err error) {
	status, err := fs.ReadFile(proc, path.Join(dir, "status"))
	if errors.Is(err, syscall.ESRCH) {
		return false, "", fs.ErrNotExist
	}
	if err != nil {
		return false, "", err
	}
	var effectiveUID, state, threads, kernel string
	for line := range strings.SplitSeq(string(status), "\n") {
		key, value, _ := strings.Cut(line, ":")
		switch key {
		case "Uid":
			if fields := strings.Fields(value); len(fields) == 4 {
				effectiveUID = fields[1]
			}
		case "PPid":
			parentPID = strings.TrimSpace(value)
		case "State":
			state = strings.TrimSpace(value)
		case "Threads":
			threads = strings.TrimSpace(value)
		case "Kthread":
			kernel = strings.TrimSpace(value)
		}
	}
	got, err := strconv.Atoi(effectiveUID)
	return got == uid && kernel != "1" && !(strings.HasPrefix(state, "Z ") && threads == "1"), parentPID, err
}

func nodeProcWorktreeLegacyKernelThread(proc fs.FS, dir string) bool {
	// Older kernels expose PF_KTHREAD in stat without a Kthread line in
	// status. Kernel threads have no userspace paths.
	stat, err := fs.ReadFile(proc, path.Join(dir, "stat"))
	if err != nil {
		return false
	}
	const pfKthread = 0x00200000
	raw := string(stat)
	end := strings.LastIndexByte(raw, ')')
	if end < 0 {
		return false
	}
	// comm is parenthesized and can itself contain spaces and parentheses.
	// Fields after it start at state (3), so flags (9) are at index 6.
	fields := strings.Fields(raw[end+1:])
	if len(fields) <= 6 {
		return false
	}
	flags, err := strconv.ParseUint(fields[6], 10, 64)
	return err == nil && flags&pfKthread != 0
}

// Procfs appends " (deleted)" to unlinked paths. A deleted descendant
// still has the worktree's directory prefix. If stripping the suffix changes
// the match, one interpretation is the worktree directory itself. Check the
// link's target so a live sibling with that literal suffix stays distinct.
func nodeProcWorktreeLinkMatches(proc fs.FS, name, target, tree string) (bool, error) {
	literal := nodeProcessPathInWorktree(target, tree)
	stripped := nodeProcessPathInWorktree(strings.TrimSuffix(target, " (deleted)"), tree)
	if literal == stripped {
		return literal, nil
	}
	info, err := fs.Stat(proc, name)
	if err != nil {
		return false, err
	}
	// Only a directory can have the worktree root's path. An unlinked
	// file may still have other hard links even with the suffix present.
	if !info.IsDir() {
		return false, nil
	}
	stat, ok := info.Sys().(*syscall.Stat_t)
	if !ok {
		return false, fs.ErrInvalid
	}
	if stat.Nlink == 0 {
		return stripped, nil
	}
	return literal, nil
}

func nodeReadProcWorktree(ctx context.Context, proc fs.FS, dir string, uid int, tree string) (bool, bool) {
	candidate, parentPID, err := nodeProcWorktreeCandidate(proc, dir, uid)
	if errors.Is(err, fs.ErrNotExist) || err == nil && !candidate {
		return false, true
	}
	if err != nil {
		return false, false
	}

	denied, failed := false, false
	readLink := func(name string, transient bool) bool {
		target, err := fs.ReadLink(proc, name)
		if err == nil {
			var matches bool
			matches, err = nodeProcWorktreeLinkMatches(proc, name, target, tree)
			if err == nil {
				return matches
			}
		}
		switch {
		case errors.Is(err, fs.ErrPermission):
			denied = true
		case transient && errors.Is(err, fs.ErrNotExist):
			// An fd closed after the directory was listed holds no file.
		default:
			failed = true
		}
		return false
	}
	if readLink(path.Join(dir, "cwd"), false) || readLink(path.Join(dir, "exe"), false) {
		return true, true
	}
	fdDir := path.Join(dir, "fd")
	fds, err := fs.ReadDir(proc, fdDir)
	if errors.Is(err, fs.ErrPermission) {
		denied = true
	} else if err != nil {
		failed = true
	}
	pin, _ := ctx.Value(nodeWorktreePinKey{}).(string)
	for _, fd := range fds {
		if ctx.Err() != nil {
			return false, false
		}
		if pin != "" && fd.Name() == pin && dir == strconv.Itoa(os.Getpid()) {
			continue
		}
		if readLink(path.Join(fdDir, fd.Name()), true) {
			return true, true
		}
	}
	if !failed && (!denied || nodeProcWorktreeKnownDaemon(proc, dir, parentPID, uid)) {
		return false, true
	}
	if uid == 0 && nodeProcWorktreeLegacyKernelThread(proc, dir) {
		return false, true
	}
	// A process may have exited (or become a zombie) during the link reads.
	candidate, _, err = nodeProcWorktreeCandidate(proc, dir, uid)
	return false, errors.Is(err, fs.ErrNotExist) || err == nil && !candidate
}

func nodeProcWorktreeKnownDaemon(proc fs.FS, dir, parentPID string, uid int) bool {
	comm, err := fs.ReadFile(proc, path.Join(dir, "comm"))
	if err != nil {
		return false
	}
	switch strings.TrimSuffix(string(comm), "\n") {
	case "sshd", "sshd-session", "(sd-pam)", "sd-pam", "ssh-agent", "gpg-agent", "tailscaled":
		return true
	case "systemd":
		if parentPID != "1" {
			return false
		}
		cgroup, err := fs.ReadFile(proc, path.Join(dir, "cgroup"))
		if err != nil {
			return false
		}
		scope := "/user@" + strconv.Itoa(uid) + ".service/init.scope"
		for line := range strings.SplitSeq(string(cgroup), "\n") {
			// Both cgroup versions use hierarchy:controllers:path.
			fields := strings.SplitN(line, ":", 3)
			if len(fields) == 3 && strings.HasSuffix(fields[2], scope) {
				return true
			}
		}
	}
	return false
}
