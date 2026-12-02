package panewire

import (
	"os"
	"path/filepath"
	"syscall"
	"testing"
	"time"
)

// A restore keeps the original incumbent path only while it is still the
// recorded executable: a regular file with an execute bit and the recorded
// bytes. Anything else, including a special file nobody writes to, selects the
// verified staged copy at once instead of blocking the rollback.
func TestReleaseRestoreSelectsTheStagedCopyWhenTheIncumbentIsUnusable(t *testing.T) {
	for name, tc := range map[string]struct {
		spoil func(*testing.T, string)
		keeps bool
	}{
		"intact": {keeps: true, spoil: func(*testing.T, string) {}},
		"replaced by a FIFO with no writer": {spoil: func(t *testing.T, path string) {
			if err := os.Remove(path); err != nil {
				t.Fatal(err)
			}
			if err := syscall.Mkfifo(path, 0700); err != nil {
				t.Fatal(err)
			}
			// Opening a FIFO for reading blocks until a writer appears; a
			// reader a failing test leaves behind is released here.
			t.Cleanup(func() {
				if file, err := os.OpenFile(path, os.O_RDWR, 0); err == nil {
					_ = file.Close()
				}
			})
		}},
		"lost its execute bit": {spoil: func(t *testing.T, path string) {
			if err := os.Chmod(path, 0600); err != nil {
				t.Fatal(err)
			}
		}},
		"different bytes": {spoil: func(t *testing.T, path string) {
			if err := os.WriteFile(path, []byte("#!/bin/sh\nexit 1\n"), 0700); err != nil {
				t.Fatal(err)
			}
		}},
		"removed": {spoil: func(t *testing.T, path string) {
			if err := os.Remove(path); err != nil {
				t.Fatal(err)
			}
		}},
	} {
		t.Run(name, func(t *testing.T) {
			store, intent, _ := prepareReleaseSupervisorFixture(t)
			intent.Phase = releaseRollback
			if err := store.writeHostIntent(intent); err != nil {
				t.Fatal(err)
			}
			moveSelector(t, store, store.targetReleaseLink(intent))
			tc.spoil(t, filepath.Join(store.root, intent.PreviousLink))
			done := make(chan error, 1)
			go func() {
				done <- store.switchReleaseSelector(t.Context(), intent, releaseSelectorTarget, releaseSelectorPrevious)
			}()
			select {
			case err := <-done:
				if err != nil {
					t.Fatal(err)
				}
			case <-time.After(5 * time.Second):
				t.Fatal("restore blocked on the incumbent path")
			}
			want := store.stagedPredecessorLink(intent)
			if tc.keeps {
				want = intent.PreviousLink
			}
			if got, err := os.Readlink(filepath.Join(store.root, releaseHostSelector)); err != nil || got != want {
				t.Fatalf("restore selected %q (%v), want %q", got, err, want)
			}
			if store.selectorState(intent) != releaseSelectorPrevious {
				t.Fatal("restored selector is not the old executable")
			}
		})
	}
}
