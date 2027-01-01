package panewire

import (
	"os"
	"time"

	"golang.org/x/sys/unix"
)

func systemBrowserSource() browserSource {
	return browserSource{
		cwd: stallProcCWD,
		darwinInfo: func(pid int) (browserIdentity, error) {
			// The kernel returns zero records for an exited pid. The
			// single-record helper turns that into an ambiguous EIO.
			rows, err := unix.SysctlKinfoProcSlice("kern.proc.pid", pid)
			if err != nil {
				return browserIdentity{}, err
			}
			if len(rows) == 0 {
				return browserIdentity{}, os.ErrNotExist
			}
			info := &rows[0]
			if int(info.Proc.P_pid) != pid {
				return browserIdentity{}, errBrowserChanged
			}
			start := info.Proc.P_starttime
			return browserIdentity{started: time.Unix(start.Sec, int64(start.Usec)*1000).UTC(), parent: int(info.Eproc.Ppid), uid: int(info.Eproc.Ucred.Uid)}, nil
		},
		darwinArgs: func(pid int) ([]byte, error) {
			return unix.SysctlRaw("kern.procargs2", pid)
		},
	}
}
