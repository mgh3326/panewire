//go:build !linux

package panewire

import "golang.org/x/sys/unix"

func chmodNodeWorktreeUnreadable(parent int, name string, mode uint32) error {
	return unix.Fchmodat(parent, name, mode, unix.AT_SYMLINK_NOFOLLOW)
}
