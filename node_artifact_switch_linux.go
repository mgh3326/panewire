package panewire

import "golang.org/x/sys/unix"

func exchangeArtifactLinks(previous, installed string) error {
	return unix.Renameat2(unix.AT_FDCWD, previous, unix.AT_FDCWD, installed, unix.RENAME_EXCHANGE)
}
