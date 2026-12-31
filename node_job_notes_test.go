package panewire

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/mgh3326/panewire/internal/fleet"
)

func jobNotesFixture(t *testing.T, fault string) (*HubClient, string, *snapshotHK) {
	t.Helper()
	root := t.TempDir()
	f := &nodeWorktreeFixture{root: root, workRoot: t.TempDir(), config: filepath.Join(root, "spawn.json")}
	hk := fakeSnapshotHK(t, &snapshotRemovalFixture{expendableFixture: &expendableFixture{nodeWorktreeFixture: f}}, fault)
	client := f.client()
	client.jobsInboxRoot = root
	return client, filepath.Join(root, "jobs", "sample"), hk
}

func runJobNotes(t *testing.T, c *HubClient) nodeJobNotesResult {
	t.Helper()
	r, code := nodeRun(t, c, nodeCommandJobNotesSave, nodeJobNotesArgs{"sample", 1})
	if code != "" {
		t.Fatal(code)
	}
	var result nodeJobNotesResult
	if err := json.Unmarshal(mustJSON(r), &result); err != nil {
		t.Fatal(err)
	}
	return result
}

func TestNodeJobNotesSave(t *testing.T) {
	c, dir, hk := jobNotesFixture(t, "")
	if r := runJobNotes(t, c); r.Outcome != "not-a-job" {
		t.Fatal(r)
	}
	for _, name := range []string{"events/entry.json", fleet.CloseOpDir + "/request.json", ".private.md", "notes/.hidden/a.md", "brief-delivered.md", "panewire-watch.log", "pane-screen.txt", "abandoned-worktree.patch", "submission.json", "spawn-failure-123.txt"} {
		writeWorktreeFile(t, dir, name, "skip")
	}
	if r := runJobNotes(t, c); r.Outcome != "none" || r.Left != 0 || hk.requests != 0 {
		t.Fatal(r)
	}
	for name, body := range map[string]string{
		"report.draft.md": "draft", "data/a.tsv": "a\tb", "b.md": "two",
		"credentials.json": "private", "image.png": "png", "large.txt": strings.Repeat("x", 65<<10),
		"a/b/c/d.md": "deep", "bad.txt": "\xff", "nul.py": "\x00",
	} {
		writeWorktreeFile(t, dir, name, body)
	}
	outside := t.TempDir()
	writeWorktreeFile(t, outside, "other.md", "outside")
	target := filepath.Join(outside, "other.md")
	if err := os.Symlink(target, filepath.Join(dir, "link.md")); err != nil {
		t.Fatal(err)
	}
	const want = "--- file: report.draft.md (5 bytes) ---\ndraft\n--- file: b.md (3 bytes) ---\ntwo\n--- file: data/a.tsv (3 bytes) ---\na\tb\n"
	key := "handover-notes/sample/sha256/" + digest(want)
	for range 2 {
		r := runJobNotes(t, c)
		if r.Outcome != "saved" || r.Saved != 3 || r.Key != key || r.Partial || r.Left != 7 || r.LeftBytes != int64(7+3+(65<<10)+4+2+len(target)) || len(r.Largest) != 6 || r.Largest[0].Path != "large.txt" || strings.Contains(string(mustJSON(r)), "credentials") {
			t.Fatalf("result=%+v", r)
		}
	}
	hk.Lock()
	defer hk.Unlock()
	if len(hk.documents) != 1 || hk.documents[key] != want || len(hk.attachments) > 0 {
		t.Fatalf("wrong evidence: %v", hk.documents)
	}
}

func TestJobNotesLimits(t *testing.T) {
	for _, tc := range []struct {
		name               string
		count, size, saved int
	}{
		{"count", 41, 1, 40}, {"bytes", 5, 64 << 10, 4},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c, dir, hk := jobNotesFixture(t, "")
			for i := range tc.count {
				writeWorktreeFile(t, dir, fmt.Sprintf("%02d.txt", i), strings.Repeat("x", tc.size))
			}
			r := runJobNotes(t, c)
			if r.Saved != tc.saved || r.Left != 1 || r.LeftBytes != int64(tc.size) {
				t.Fatal(r)
			}
			hk.Lock()
			defer hk.Unlock()
			if strings.Contains(hk.documents[r.Key], fmt.Sprintf("%02d.txt", tc.saved)) {
				t.Fatal("saved past the limit")
			}
		})
	}
	t.Run("entries", func(t *testing.T) {
		old := jobNotesMaxEntries
		jobNotesMaxEntries = 2
		t.Cleanup(func() { jobNotesMaxEntries = old })
		c, dir, _ := jobNotesFixture(t, "")
		for _, name := range []string{"a.bin", "b.bin", "c.bin"} {
			writeWorktreeFile(t, dir, name, "x")
		}
		if r := runJobNotes(t, c); !r.Partial || r.Left != 2 {
			t.Fatal(r)
		}
	})
}

func TestJobNotesFailedUploadCountsAllFiles(t *testing.T) {
	c, dir, _ := jobNotesFixture(t, "document")
	writeWorktreeFile(t, dir, "draft.md", "note")
	writeWorktreeFile(t, dir, "data.png", "data!")
	r := runJobNotes(t, c)
	if r.Outcome != "save_failed" || r.Reason != "save_failed" || r.Saved != 0 || r.Key != "" || r.Left != 2 || r.LeftBytes != 9 || len(r.Largest) != 2 {
		t.Fatal(r)
	}
}

func TestNodeCommandJobNotesValidation(t *testing.T) {
	if nodeCommandRunBudget(nodeCommandJobNotesSave) != 12*time.Second {
		t.Fatal("wrong budget")
	}
	for _, args := range []string{`{"job":"../other","task":1}`, `{"job":"sample","task":0}`, `{"job":"sample","task":"1"}`, `{"job":"sample","task":1,"path":"a"}`} {
		if _, ok := parseNodeCommandArgs(nodeCommandJobNotesSave, []byte(args)); ok {
			t.Fatalf("accepted %s", args)
		}
	}
	for _, raw := range []string{`{"outcome":"none"}`, `{"outcome":"none","saved":0,"left":0,"left_bytes":0,"partial":null}`} {
		if _, ok := canonicalNodeCommandResult(nodeCommandJobNotesSave, []byte(raw)); ok {
			t.Fatalf("accepted %s", raw)
		}
	}
	for _, path := range []string{"credentials.json", "outside/../name", "/outside", "bad\nname", "events/entry.json"} {
		r := nodeJobNotesResult{Outcome: "none", Left: 1, Largest: []jobNoteFile{{Path: path}}}
		if validNodeJobNotesResult(r) {
			t.Fatalf("accepted %q", path)
		}
	}
}

func TestNodeCommandJobNotesRequiredSizes(t *testing.T) {
	const prefix = `{"outcome":"none","saved":0,"left":2,"left_bytes":100,"partial":false,"largest":[{"path":"data.bin"`
	for _, tc := range []struct {
		field string
		want  bool
	}{
		{"", false}, {`,"size":null`, false}, {`,"size":0`, true}, {`,"size":0,"Size":0`, false}, {`,"size":1,"size":0`, false},
	} {
		raw := prefix + tc.field + `}]} `
		if _, ok := canonicalNodeCommandResult(nodeCommandJobNotesSave, []byte(raw)); ok != tc.want {
			t.Errorf("size fields %q valid=%v", tc.field, ok)
		}
	}
}

func TestJobNotesHardLinks(t *testing.T) {
	c, dir, hk := jobNotesFixture(t, "")
	const marker = "synthetic fixture marker"
	writeWorktreeFile(t, dir, "credentials.json", marker)
	writeWorktreeFile(t, dir, "report.draft.md", "progress")
	if err := os.Link(filepath.Join(dir, "credentials.json"), filepath.Join(dir, "notes.txt")); err != nil {
		t.Fatal(err)
	}
	r := runJobNotes(t, c)
	hk.Lock()
	defer hk.Unlock()
	for _, doc := range hk.documents {
		if strings.Contains(doc, marker) {
			t.Error("linked contents reached the evidence endpoint")
		}
	}
	if r.Saved != 1 || r.Left != 2 || r.LeftBytes != 2*int64(len(marker)) || len(r.Largest) != 1 || r.Largest[0].Path != "notes.txt" {
		t.Errorf("inventory=%+v", r)
	}
	root, err := os.Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer root.Close()
	var walk jobNotesWalk
	walk.scan(t.Context(), root, "")
	if len(walk.candidates) != 1 || walk.candidates[0].Path != "report.draft.md" {
		t.Fatal("linked file selected as candidate")
	}
	// A second link can also appear after the inventory.
	if err := os.Link(filepath.Join(dir, "report.draft.md"), filepath.Join(dir, "alias.bin")); err != nil {
		t.Fatal(err)
	}
	if _, ok := readJobNote(root, walk.candidates[0]); ok {
		t.Error("opened file with a new hard link was read")
	}
}

func TestJobNotesEvidenceWireLimit(t *testing.T) {
	c, dir, hk := jobNotesFixture(t, "")
	for _, name := range []string{"a.txt", "b.txt"} {
		writeWorktreeFile(t, dir, name, strings.Repeat("&", 64<<10))
	}
	writeWorktreeFile(t, dir, "c.txt", "small")
	r := runJobNotes(t, c)
	hk.Lock()
	defer hk.Unlock()
	doc := hk.documents[r.Key]
	if !fleet.TaskEvidenceFits(r.Key, "sample", 1, doc) {
		t.Error("oversize request reached hk")
	}
	if r.Saved != 2 || r.Left != 1 || r.LeftBytes != 64<<10 || !strings.Contains(doc, "a.txt") || strings.Contains(doc, "b.txt") || !strings.Contains(doc, "c.txt") {
		t.Errorf("selection=%+v", r)
	}
}

func TestJobNotesRejectSameSizeReplacement(t *testing.T) {
	dir := t.TempDir()
	const marker = "fixture replacement"
	writeWorktreeFile(t, dir, "notes.txt", strings.Repeat("x", len(marker)))
	writeWorktreeFile(t, dir, "credentials.json", marker)
	root, err := os.Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer root.Close()
	var walk jobNotesWalk
	walk.scan(t.Context(), root, "")
	if len(walk.candidates) != 1 || walk.candidates[0].Path != "notes.txt" {
		t.Fatal("expected one text candidate")
	}
	if err := os.Rename(filepath.Join(dir, "credentials.json"), filepath.Join(dir, "notes.txt")); err != nil {
		t.Fatal(err)
	}
	body, key, chosen := walk.document(t.Context(), root, nodeJobNotesArgs{Job: "sample", Task: 1})
	if body != "" || key != "" || len(chosen) != 0 {
		t.Error("same-size replacement entered evidence")
	}
	var inventory nodeJobNotesResult
	inventory.countLeft(walk.left)
	if inventory.Left != 2 || inventory.LeftBytes != 2*int64(len(marker)) || len(inventory.Largest) != 1 || inventory.Largest[0].Path != "notes.txt" {
		t.Errorf("inventory=%+v", inventory)
	}
}

func TestJobNotesDeepInventoryBounds(t *testing.T) {
	dir := t.TempDir()
	writeWorktreeFile(t, dir, "short.bin", "ok")
	root, err := os.OpenRoot(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer root.Close()
	// Relative creation keeps this fixture independent of the host path limit.
	deep := root
	for range 16 {
		name := strings.Repeat("d", 180)
		if err := deep.Mkdir(name, 0700); err != nil {
			t.Fatal(err)
		}
		child, err := deep.OpenRoot(name)
		if err != nil {
			t.Fatal(err)
		}
		defer child.Close()
		deep = child
	}
	const count = 150
	for i := range count {
		if err := deep.WriteFile(fmt.Sprintf("item-%03d.txt", i), []byte("abc"), 0600); err != nil {
			t.Fatal(err)
		}
	}
	d, err := root.Open(".")
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	var walk jobNotesWalk
	walk.scan(t.Context(), d, "")
	var retained int
	for _, file := range walk.left {
		retained += len(file.Path)
	}
	if retained != len("short.bin") {
		t.Errorf("retained %d path bytes, want only the short path", retained)
	}
	var result nodeJobNotesResult
	result.countLeft(walk.left)
	if walk.partial || len(walk.candidates) != 0 || result.Left != count+1 || result.LeftBytes != count*3+2 || len(result.Largest) != 1 || result.Largest[0].Path != "short.bin" {
		t.Fatalf("partial=%v candidates=%d result=%+v", walk.partial, len(walk.candidates), result)
	}
}
