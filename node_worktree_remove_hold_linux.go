package panewire

import (
	"errors"
	"fmt"
	"io/fs"

	"golang.org/x/sys/unix"
)

// O_PATH pins an unreadable directory on kernels predating fchmodat2.
// The procfs descriptor refers to that inode even if its name is replaced.
func chmodNodeWorktreeUnreadable(parent int, name string, mode uint32) error {
	if err := unix.Fchmodat(parent, name, mode, unix.AT_SYMLINK_NOFOLLOW); !errors.Is(err, unix.EOPNOTSUPP) &&
		!errors.Is(err, unix.ENOSYS) {
		return err
	}
	fd, err := unix.Openat(parent, name, unix.O_PATH|unix.O_NOFOLLOW|unix.O_DIRECTORY|unix.O_CLOEXEC, 0)
	if err != nil {
		return err
	}
	defer unix.Close(fd)
	var info unix.Stat_t
	if err := unix.Fstat(fd, &info); err != nil {
		return err
	}
	if info.Mode&unix.S_IFMT != unix.S_IFDIR {
		return fs.ErrInvalid
	}
	return unix.Chmod(fmt.Sprintf("/proc/self/fd/%d", fd), mode)
}
