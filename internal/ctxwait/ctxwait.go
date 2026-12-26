// Package ctxwait holds the one wall-clock wait a context can end, for the
// root package and every internal package.
package ctxwait

import (
	"context"
	"time"
)

// Sleep waits for d and returns nil, or returns ctx's error as soon as ctx
// ends.
func Sleep(ctx context.Context, d time.Duration) error {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}
