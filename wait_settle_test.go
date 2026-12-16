package panewire

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"path/filepath"
	"testing"
	"time"

	"github.com/mgh3326/panewire/internal/durable"
)

func TestFileWaitRequiresSettleAndHashesOnce(t *testing.T) {
	store := NewMemoryStore(t)
	defer store.Close()
	path := filepath.Join(t.TempDir(), "answer.md")
	if err := durable.ReplaceFileAtomically(path, ".answer-*", []byte("partial fixture body"), 0600); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	firstPoll := make(chan struct{})
	continueWait := make(chan struct{})
	var polls int
	resultCh := make(chan FileWaitResult, 1)
	errCh := make(chan error, 1)
	go func() {
		result, err := waitFile(ctx, store, path, 100*time.Millisecond, func() error {
			polls++
			switch polls {
			case 1:
				close(firstPoll)
				<-continueWait
			case 2:
				return durable.ReplaceFileAtomically(path, ".answer-*", []byte("final fixture body"), 0600)
			}
			return nil
		})
		resultCh <- result
		errCh <- err
	}()
	<-firstPoll
	close(continueWait)
	result := <-resultCh
	if err := <-errCh; err != nil {
		t.Fatal(err)
	}
	want := sha256.Sum256([]byte("final fixture body"))
	if result.Digest != hex.EncodeToString(want[:]) || result.DigestReads != 1 {
		t.Fatalf("result=%+v", result)
	}
	if store.ContainsPayload("final fixture body") {
		t.Fatal("file body must not be persisted")
	}
}

// TestFileWaitSettleThroughExportedWaitFile drives the exported WaitFile, not
// the private waitFile seam, so a WaitFile that passes the wrong settle is
// caught. The file is complete before the call, so settle only decides how
// long the digest is held back: the first observation starts the stability
// clock, and WaitFile cannot return before settle has elapsed on it. The check
// is a lower bound on wall-clock time, which a correct WaitFile always meets,
// so it cannot flake on a slow host. No sleep: the call itself is the wait.
func TestFileWaitSettleThroughExportedWaitFile(t *testing.T) {
	const settle = 100 * time.Millisecond
	store := NewMemoryStore(t)
	defer store.Close()
	path := filepath.Join(t.TempDir(), "answer.md")
	body := []byte("settled fixture body")
	if err := durable.ReplaceFileAtomically(path, ".answer-*", body, 0600); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	started := time.Now()
	result, err := WaitFile(ctx, store, path, settle)
	elapsed := time.Since(started)
	if err != nil {
		t.Fatal(err)
	}
	if elapsed < settle {
		t.Fatalf("WaitFile returned after %v, before the %v settle window elapsed: WaitFile did not pass its settle to waitFile", elapsed, settle)
	}
	want := sha256.Sum256(body)
	if result.Digest != hex.EncodeToString(want[:]) || result.DigestReads != 1 {
		t.Fatalf("result=%+v", result)
	}
}
