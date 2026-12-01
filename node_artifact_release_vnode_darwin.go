package panewire

import (
	"os"
	"runtime"
	"unsafe"

	"golang.org/x/sys/unix"
)

// darwinReleaseVnodePath obtains the kernel's spelling for an opened file.
// The path identifies the lsof record. Only the mapped device and inode
// reported by lsof can prove the running image.
func darwinReleaseVnodePath(path string) (string, error) {
	file, err := os.OpenFile(path, unix.O_EVTONLY, 0)
	if err != nil {
		return "", err
	}
	defer file.Close()
	buf := new([unix.PathMax]byte)
	// FcntlInt passes the buffer address to the kernel as an integer.
	var pin runtime.Pinner
	pin.Pin(buf)
	defer pin.Unpin()
	if _, err := unix.FcntlInt(file.Fd(), unix.F_GETPATH, int(uintptr(unsafe.Pointer(buf)))); err != nil {
		return "", err
	}
	return unix.ByteSliceToString(buf[:]), nil
}
