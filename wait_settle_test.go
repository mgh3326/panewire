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
