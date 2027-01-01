package panewire

import (
	"os"
	"time"

	"golang.org/x/sys/unix"
)

func systemBrowserSource() browserSource {
	return browserSource{
		cwd: stallProcCWD,
		darwinStart: func(pid int) (time.Time, error) {
			info, err := unix.SysctlKinfoProc("kern.proc.pid", pid)
			if err != nil {
				return time.Time{}, err
			}
			if int(info.Proc.P_pid) != pid {
				return time.Time{}, os.ErrNotExist
			}
			start := info.Proc.P_starttime
			return time.Unix(start.Sec, int64(start.Usec)*1000).UTC(), nil
		},
		darwinArgs: func(pid int) ([]byte, error) {
			return unix.SysctlRaw("kern.procargs2", pid)
		},
	}
}
