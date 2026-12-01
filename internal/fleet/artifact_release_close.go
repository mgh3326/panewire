package fleet

import (
	"context"
	"errors"
)

// LockReleaseCloseOps takes the same exclusive lock used for close-ops
// enablement, then verifies the durable operator withdrawal and local
// settlement. The hub inventory proof is a separate admission input.
func LockReleaseCloseOps(ctx context.Context, jobs string) (func(), error) {
	if jobs == "" {
		return nil, errors.New("release close-ops root is missing")
	}
	unlock, err := closeOpsLock(ctx, jobs, true)
	if err != nil {
		return nil, err
	}
	draining, err := closeOpsDraining(jobs)
	if err != nil || !draining {
		unlock()
		return nil, errors.New("release requires close-ops withdrawal")
	}
	pending, err := PendingHubCloseJobs(jobs)
	if err != nil || len(pending) != 0 {
		unlock()
		return nil, errors.New("release requires settled close ops")
	}
	return unlock, nil
}
