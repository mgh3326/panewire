//go:build !darwin

package panewire

import "errors"

func darwinReleaseVnodePath(string) (string, error) {
	return "", errors.New("Darwin vnode path unavailable on this platform")
}
