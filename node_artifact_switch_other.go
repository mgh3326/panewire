//go:build !darwin

package panewire

import "os"

func (a *nodeArtifact) publishArtifactLink(staged, installed, _ string) error {
	return os.Rename(staged, installed)
}
