package panewire

import "golang.org/x/sys/unix"

func exchangeArtifactLinks(previous, installed string) error {
	return unix.RenamexNp(previous, installed, unix.RENAME_SWAP)
}
