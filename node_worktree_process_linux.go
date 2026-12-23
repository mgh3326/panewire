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
func nodeProcWorktreeCandidate(proc fs.FS, dir string, uid int) (bool, error) {
	status, err := fs.ReadFile(proc, path.Join(dir, "status"))
	if errors.Is(err, syscall.ESRCH) {
		return false, fs.ErrNotExist
	}
	if err != nil {
		return false, err
	}
	var effectiveUID, state, threads, kernel string
	for line := range strings.SplitSeq(string(status), "\n") {
		key, value, _ := strings.Cut(line, ":")
		switch key {
		case "Uid":
			if fields := strings.Fields(value); len(fields) == 4 {
				effectiveUID = fields[1]
			}
		case "State":
			state = strings.TrimSpace(value)
		case "Threads":
			threads = strings.TrimSpace(value)
		case "Kthread":
			kernel = strings.TrimSpace(value)
		}
	}
	got, err := strconv.Atoi(effectiveUID)
	return got == uid && kernel != "1" && !(strings.HasPrefix(state, "Z ") && threads == "1"), err
}

func nodeReadProcWorktree(ctx context.Context, proc fs.FS, dir string, uid int, tree string) (bool, bool) {
	candidate, err := nodeProcWorktreeCandidate(proc, dir, uid)
	if errors.Is(err, fs.ErrNotExist) || err == nil && !candidate {
		return false, true
	}
	if err != nil {
		return false, false
	}

	denied, failed := false, false
	readLink := func(name string, transient bool) bool {
		target, err := fs.ReadLink(proc, name)
		switch {
		case err == nil:
			return nodeProcessPathInWorktree(target, tree) ||
				nodeProcessPathInWorktree(strings.TrimSuffix(target, " (deleted)"), tree)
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
	for _, fd := range fds {
		if ctx.Err() != nil {
			return false, false
		}
		if readLink(path.Join(fdDir, fd.Name()), true) {
			return true, true
		}
	}
	if !failed && (!denied || nodeProcWorktreeKnownDaemon(proc, dir)) {
		return false, true
	}
	// A process may have exited (or become a zombie) during the link reads.
	candidate, err = nodeProcWorktreeCandidate(proc, dir, uid)
	return false, errors.Is(err, fs.ErrNotExist) || err == nil && !candidate
}

func nodeProcWorktreeKnownDaemon(proc fs.FS, dir string) bool {
	comm, err := fs.ReadFile(proc, path.Join(dir, "comm"))
	if err != nil {
		return false
	}
	switch strings.TrimSuffix(string(comm), "\n") {
	case "sshd", "sshd-session", "(sd-pam)", "sd-pam", "ssh-agent", "gpg-agent", "tailscaled":
		return true
	}
	return false
}
