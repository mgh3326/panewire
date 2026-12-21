//go:build darwin

package panewire

import (
	"errors"
	"syscall"
)

// releaseArtifactStartUnsupported reports whether a child start failed because
// the candidate cannot execute on this host: a bad executable format or, on
// darwin, an architecture this host does not support.
func releaseArtifactStartUnsupported(err error) bool {
	return errors.Is(err, syscall.ENOEXEC) || errors.Is(err, syscall.EBADARCH)
}
