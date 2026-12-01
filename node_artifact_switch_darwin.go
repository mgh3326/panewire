package panewire

import (
	"os"

	"golang.org/x/sys/unix"
)

func (a *nodeArtifact) publishArtifactLink(staged, installed, from string) error {
	if from == "" {
		return os.Rename(staged, installed)
	}
	// On macOS 26 rename-over can make a concurrent lookup through the
	// installed symlink fail with EINVAL. Exchange keeps both entries live.
	if err := unix.RenamexNp(staged, installed, unix.RENAME_SWAP); err != nil {
		return &os.LinkError{Op: "rename swap", Old: staged, New: installed, Err: err}
	}
	if a.afterVersionExchange != nil {
		a.afterVersionExchange()
	}
	// Recovery recognizes either version at the staged path if we stop here.
	return os.Remove(staged)
}
