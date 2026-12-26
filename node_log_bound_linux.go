//go:build linux

package panewire

import "os"

// nodeStderrPath names descriptor 2 through procfs (node_log_bound.go). A
// file already unlinked reads back with " (deleted)" and fails the path check.
func nodeStderrPath() (string, error) {
	return os.Readlink("/proc/self/fd/2")
}
