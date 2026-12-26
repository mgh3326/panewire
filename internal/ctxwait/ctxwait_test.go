package ctxwait

import (
	"context"
	"errors"
	"testing"
	"time"
)

func TestSleepEndsAtTheDurationOrTheContext(t *testing.T) {
	if err := Sleep(t.Context(), time.Millisecond); err != nil {
		t.Fatalf("a finished wait returned %v", err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if err := Sleep(ctx, time.Hour); !errors.Is(err, context.Canceled) {
		t.Fatalf("a canceled wait returned %v, want context.Canceled", err)
	}
}
