//go:build !darwin

package panewire

import (
	"errors"
	"syscall"
)

// releaseArtifactStartUnsupported reports whether a child start failed because
// the candidate cannot execute on this host. EBADARCH exists only on darwin;
// ENOEXEC is the portable bad executable format error.
func releaseArtifactStartUnsupported(err error) bool {
	return errors.Is(err, syscall.ENOEXEC)
}
