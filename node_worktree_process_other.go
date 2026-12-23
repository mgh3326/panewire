//go:build !linux && !darwin

package panewire

import "context"

func nodeScanWorktreeProcesses(context.Context, string) (bool, bool) {
	return false, false
}
