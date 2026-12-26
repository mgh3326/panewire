//go:build darwin

package panewire

import (
	"runtime"
	"unsafe"

	"golang.org/x/sys/unix"
)

// nodeStderrPath asks the kernel for the path of descriptor 2 (F_GETPATH), the
// same way darwinReleaseVnodePath does for an opened file (node_log_bound.go).
func nodeStderrPath() (string, error) {
	buf := new([unix.PathMax]byte)
	// FcntlInt passes the buffer address to the kernel as an integer.
	var pin runtime.Pinner
	pin.Pin(buf)
	defer pin.Unpin()
	if _, err := unix.FcntlInt(2, unix.F_GETPATH, int(uintptr(unsafe.Pointer(buf)))); err != nil {
		return "", err
	}
	return unix.ByteSliceToString(buf[:]), nil
}
