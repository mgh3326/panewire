package panewire

import (
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
)

func TestReleaseArtifactPredecessorCopy(t *testing.T) {
	store, _ := releaseArtifactTestStore(t)
	source := filepath.Join(t.TempDir(), "panewire")
	body := releaseArtifactTestScript(releaseArtifactTestTag)
	if err := os.WriteFile(source, body, 0755); err != nil {
		t.Fatal(err)
	}
	before, err := os.Stat(source)
	if err != nil {
		t.Fatal(err)
	}
	beforeInode := before.Sys().(*syscall.Stat_t).Ino

	record, err := store.stageReleasePredecessor(context.Background(), source)
	if err != nil {
		t.Fatalf("stage predecessor: %v", err)
	}
	if record.Kind != releaseArtifactPredecessorKind || record.Source != source || record.Digest != releaseArtifactTestDigest(body) ||
		record.Size != int64(len(body)) || record.StagedAt.IsZero() {
		t.Fatalf("record = %+v", record)
	}
	copied := filepath.Join(store.predecessorDigestDir(record.Digest), releaseArtifactPredecessorName)
	if err := verifyReleaseArtifactFile(copied, record); err != nil {
		t.Fatalf("predecessor copy does not verify: %v", err)
	}
	info, err := os.Lstat(copied)
	if err != nil {
		t.Fatal(err)
	}
	if info.Mode().Perm() != 0700 {
		t.Errorf("predecessor copy mode = %v, want 0700", info.Mode().Perm())
	}
	copiedBytes, err := os.ReadFile(copied)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(copiedBytes, body) {
		t.Error("predecessor copy bytes differ from the running executable")
	}

	after, err := os.Stat(source)
	if err != nil {
		t.Fatal(err)
	}
	afterBytes, err := os.ReadFile(source)
	if err != nil {
		t.Fatal(err)
	}
	if afterInode := after.Sys().(*syscall.Stat_t).Ino; afterInode != beforeInode {
		t.Errorf("source inode changed from %d to %d", beforeInode, afterInode)
	}
	if after.Mode() != before.Mode() || !bytes.Equal(afterBytes, body) || after.Size() != before.Size() {
		t.Errorf("source file changed: mode %v -> %v, size %d -> %d, bytes equal %v",
			before.Mode(), after.Mode(), before.Size(), after.Size(), bytes.Equal(afterBytes, body))
	}

	again, err := store.stageReleasePredecessor(context.Background(), source)
	if err != nil {
		t.Fatalf("restage predecessor: %v", err)
	}
	if again.Digest != record.Digest || again.Source != record.Source {
		t.Errorf("restaged record = %+v, want the same digest and source", again)
	}
}

func TestReleaseArtifactPredecessorRefusals(t *testing.T) {
	store, _ := releaseArtifactTestStore(t)
	for _, source := range []string{"", "panewire", t.TempDir()} {
		_, err := store.stageReleasePredecessor(context.Background(), source)
		var refusal *releaseArtifactRefusal
		if !errors.As(err, &refusal) {
			t.Errorf("stage predecessor(%q) error = %v, want a refusal", source, err)
		}
	}
}

func TestReleaseArtifactPredecessorHealsUnverifiedCopy(t *testing.T) {
	store, _ := releaseArtifactTestStore(t)
	source := filepath.Join(t.TempDir(), "panewire")
	body := releaseArtifactTestScript(releaseArtifactTestTag)
	if err := os.WriteFile(source, body, 0755); err != nil {
		t.Fatal(err)
	}
	record, err := store.stageReleasePredecessor(context.Background(), source)
	if err != nil {
		t.Fatalf("first stage: %v", err)
	}
	copied := filepath.Join(store.predecessorDigestDir(record.Digest), releaseArtifactPredecessorName)
	if err := os.WriteFile(copied, []byte("corrupt"), 0700); err != nil {
		t.Fatal(err)
	}

	healed, err := store.stageReleasePredecessor(context.Background(), source)
	if err != nil {
		t.Fatalf("stage over a corrupt predecessor: %v", err)
	}
	if err := verifyReleaseArtifactFile(copied, healed); err != nil {
		t.Fatalf("healed predecessor does not verify: %v", err)
	}
	if healed.Digest != record.Digest {
		t.Errorf("healed digest = %s, want %s", healed.Digest, record.Digest)
	}
	entries, err := os.ReadDir(store.tmpDir())
	if err != nil {
		t.Fatal(err)
	}
	quarantined := 0
	for _, entry := range entries {
		if strings.HasPrefix(entry.Name(), "quarantine-") {
			quarantined++
		}
	}
	if quarantined != 1 {
		t.Errorf("quarantined directories = %d, want 1", quarantined)
	}
}
