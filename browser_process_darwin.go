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
			info, err := unix.SysctlKinfoProc("kern.proc.pid", pid)
			if err != nil {
				return browserIdentity{}, err
			}
			if int(info.Proc.P_pid) != pid {
				return browserIdentity{}, os.ErrNotExist
			}
			start := info.Proc.P_starttime
			return browserIdentity{started: time.Unix(start.Sec, int64(start.Usec)*1000).UTC(), parent: int(info.Eproc.Ppid), uid: int(info.Eproc.Ucred.Uid)}, nil
		},
		darwinArgs: func(pid int) ([]byte, error) {
			return unix.SysctlRaw("kern.procargs2", pid)
		},
	}
}
