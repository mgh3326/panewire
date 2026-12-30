package panewire

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"golang.org/x/sys/unix"
)

type snapshotHK struct {
	sync.Mutex
	requests    int
	attachments map[string]string
	documents   map[string]string
	types       map[string]string
	onRequest   func() // runs as each request arrives
}

func fakeSnapshotHK(t *testing.T, f *snapshotRemovalFixture, fault string) *snapshotHK {
	t.Helper()
	h := &snapshotHK{attachments: map[string]string{}, documents: map[string]string{}, types: map[string]string{}}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		h.Lock()
		defer h.Unlock()
		h.requests++
		if h.onRequest != nil {
			h.onRequest()
		}
		if r.Header.Get("Authorization") != "Bearer node-fixture" {
			t.Error("wrong node authorization")
			w.WriteHeader(http.StatusForbidden)
			return
		}
		body, err := io.ReadAll(r.Body)
		if err != nil {
			t.Error(err)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.URL.Path == "/v1/attachments" && r.Method == "PUT":
			if r.Header.Get("X-HK-Ref") != "task:1" {
				t.Error("wrong task")
			}
			switch fault {
			case "timeout":
				<-r.Context().Done()
				return
			case "refused", "secret_like_content":
				w.WriteHeader(400)
				fmt.Fprintf(w, `{"error":%q}`, fault)
				return
			}
			sum := digest(string(body))
			h.attachments[sum] = string(body)
			h.types[r.Header.Get("X-HK-Name")] = r.Header.Get("Content-Type")
			fmt.Fprintf(w, `{"attachment":{"sha256":%q,"size_bytes":%d}}`, sum, len(body))
		case r.Method == "GET" && strings.HasPrefix(r.URL.Path, "/v1/attachments/"):
			data, ok := h.attachments[filepath.Base(r.URL.Path)]
			if !ok {
				t.Error("unknown attachment")
			}
			if fault == "readback" {
				data = strings.Repeat("x", len(data))
			}
			w.Header().Set("Content-Type", "application/octet-stream")
			io.WriteString(w, data)
		case r.Method == "PUT" && strings.HasPrefix(r.URL.Path, "/v1/documents/"):
			var doc struct {
				Key, Kind, Body string
				Task            int64 `json:"task_id"`
			}
			if json.Unmarshal(body, &doc) != nil || doc.Kind != "evidence" || doc.Task != 1 || doc.Key != strings.TrimPrefix(r.URL.Path, "/v1/documents/") {
				t.Error("wrong evidence metadata")
			}
			h.documents[doc.Key] = doc.Body
			sum := digest(doc.Body)
			if fault == "document" {
				sum = digest("different")
			}
			fmt.Fprintf(w, `{"document":{"key":%q,"sha256":%q}}`, doc.Key, sum)
		default:
			t.Error("unexpected hk request")
			w.WriteHeader(404)
		}
	}))
	t.Cleanup(server.Close)
	// A node override must govern the entire save, even with a working default.
	other := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		t.Error("save reached the default hk endpoint")
		w.WriteHeader(http.StatusForbidden)
	}))
	t.Cleanup(other.Close)
	configured := writeHandoffkeepEnv(t, "HANDOFFKEEP_URL="+server.URL, "HANDOFFKEEP_TOKEN_SVC_PANEWIRE=node-fixture")
	writeWorktreeFile(t, f.root, "spawn.json", fmt.Sprintf(`{"enabled":true,"work_root":%q,"workspace":"sample","herdr_session":"test","handoffkeep_env":%q}`, f.workRoot, configured))
	t.Setenv("HANDOFFKEEP_URL", other.URL)
	t.Setenv("HANDOFFKEEP_TOKEN_SVC_PANEWIRE", "fixture")
	t.Setenv("HANDOFFKEEP_CF_ACCESS_CLIENT_ID", "")
	t.Setenv("HANDOFFKEEP_CF_ACCESS_CLIENT_SECRET", "")
	return h
}

func TestWorktreeRemoveSnapshotSave(t *testing.T) {
	f := newSnapshotRemoval(t)
	h := fakeSnapshotHK(t, f, "")
	paths := []string{"empty", "image.png", "intent", "sub/노트"}
	bodies := []string{"", "\x89PNG\r\n\x1a\n\x00", "intent bytes", "local text\n"}
	for i, name := range paths {
		writeWorktreeFile(t, f.dir, name, bodies[i])
	}
	if err := os.Chmod(filepath.Join(f.dir, "empty"), 0755); err != nil {
		t.Fatal(err)
	}
	nodeGit(t, f.dir, "add", "-N", "intent")
	result := f.check(t, nodeRemoveRemoved)
	h.Lock()
	defer h.Unlock()
	key, _ := result["saved_document"].(string)
	body := h.documents[key]
	var doc nodeSavedDocument
	if json.Unmarshal([]byte(body), &doc) != nil || key != "handover-untracked/sample/sha256/"+digest(body) || doc.Version != 1 || doc.Job != f.proof.Job || doc.Task != f.proof.Task || doc.Commit != f.proof.Commit || len(doc.Files) != 4 || len(h.attachments) != 3 || result["saved_total"] != float64(4) {
		t.Fatal("incomplete recovery document or reply")
	}
	if !reflect.DeepEqual(h.types, map[string]string{"image.png": "image/png", "intent": "text/plain", "노트": "text/plain"}) {
		t.Fatal("wrong attachment names or types")
	}
	var reply []nodeSavedPath
	for i, file := range doc.Files {
		mode := os.FileMode(0600)
		attachment := digest(bodies[i])
		if i == 0 {
			mode = 0755
			attachment = ""
		}
		want := nodeSavedPath{paths[i], digest(bodies[i]), attachment}
		if file.nodeSavedPath != want || file.Size != int64(len(bodies[i])) || file.Mode != mode || h.attachments[attachment] != bodies[i] {
			t.Fatalf("wrong recovery entry for %q", paths[i])
		}
		reply = append(reply, want)
	}
	got, _ := json.Marshal(result["saved"])
	var reported []nodeSavedPath
	if json.Unmarshal(got, &reported) != nil || !reflect.DeepEqual(reported, reply) {
		t.Fatal("wrong saved answer")
	}
}

func TestWorktreeRemoveSnapshotSaveFailure(t *testing.T) {
	for _, fault := range []string{"refused", "readback", "document", "timeout", "secret_like_content"} {
		t.Run(fault, func(t *testing.T) {
			f := newSnapshotRemoval(t)
			fakeSnapshotHK(t, f, fault)
			writeWorktreeFile(t, f.dir, "note", "local")
			if fault == "timeout" {
				f.client.nodeSnapshotSaveTimeout = 50 * time.Millisecond
			}
			want := "save_failed"
			if fault == "secret_like_content" {
				want = fault
			}
			if got := f.check(t, nodeRemoveUntrackedUnsaved, "note"); got["reason"] != want {
				t.Fatal(got)
			}
		})
	}
}

func TestWorktreeRemoveSnapshotChangedAfterSave(t *testing.T) {
	for _, tc := range []string{"edit", "add", "delete", "chmod", "in-place"} {
		t.Run(tc, func(t *testing.T) {
			f := newSnapshotRemoval(t)
			fakeSnapshotHK(t, f, "")
			writeWorktreeFile(t, f.dir, "note", "local")
			name := "note"
			if tc == "add" {
				name = "new"
			}
			f.client.nodeWorktreeHoldRename = func(from int, src string, to int, dst string) error {
				if src == filepath.Base(f.dir) {
					switch tc {
					case "edit", "add", "in-place":
						writeWorktreeFile(t, f.dir, name, "other")
					case "delete":
						if err := os.Remove(filepath.Join(f.dir, name)); err != nil {
							t.Fatal(err)
						}
					case "chmod":
						if err := os.Chmod(filepath.Join(f.dir, name), 0700); err != nil {
							t.Fatal(err)
						}
					}
					if tc == "in-place" {
						return unix.EXDEV
					}
				}
				return unix.Renameat(from, src, to, dst)
			}
			if got := f.check(t, nodeRemoveUntrackedUnsaved, name); got["reason"] != "changed_after_save" {
				t.Fatal(got)
			}
		})
	}
}

func TestWorktreeRemoveSnapshotSaveRetry(t *testing.T) {
	f := newSnapshotRemoval(t)
	h := fakeSnapshotHK(t, f, "")
	writeWorktreeFile(t, f.dir, "a", "first")
	writeWorktreeFile(t, f.dir, "b", "second")
	f.client.nodeWorktreeHoldRename = func(int, string, int, string) error { return unix.EIO }
	f.check(t, nodeOutcomeGitFailed)
	h.Lock()
	if len(h.documents) != 1 {
		t.Error("first save missing")
	}
	h.Unlock()
	f.client.nodeWorktreeHoldRename = nil
	f.check(t, nodeRemoveRemoved)
	h.Lock()
	defer h.Unlock()
	if len(h.documents) != 1 || len(h.attachments) != 2 {
		t.Fatal("retry duplicated evidence")
	}
}

func TestWorktreeRemoveSnapshotEligibility(t *testing.T) {
	for _, tc := range []struct{ reason, name string }{
		{"not_regular", "link"}, {"unreadable", "private"}, {"too_many", "extra"}, {"too_large", "large"},
		{"credential_name", "sub/.ENV.local"}, {"type_not_accepted", "binary"}, {"type_not_accepted", "archive.ZIP"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if tc.reason == "unreadable" && os.Geteuid() == 0 {
				t.Skip("root bypasses file read permission")
			}
			f := newSnapshotRemoval(t)
			h := fakeSnapshotHK(t, f, "")
			writeWorktreeFile(t, f.dir, "a", "eligible")
			path := filepath.Join(f.dir, tc.name)
			var err error
			switch tc.reason {
			case "not_regular":
				err = os.Symlink("a", path)
			case "too_many":
				for i := 0; i < 64; i++ {
					writeWorktreeFile(t, f.dir, fmt.Sprintf("extra%d", i), "ok")
				}
			default:
				writeWorktreeFile(t, f.dir, tc.name, "data")
				switch tc.reason {
				case "unreadable":
					err = os.Chmod(path, 0)
				case "too_large":
					err = os.Truncate(path, nodeSnapshotMaxBytes+1)
				case "type_not_accepted":
					if tc.name == "binary" {
						writeWorktreeFile(t, f.dir, tc.name, "hello\x00")
					}
				}
			}
			if err != nil {
				t.Fatal(err)
			}
			got := f.check(t, nodeRemoveUntrackedUnsaved)
			if tc.reason == "too_many" {
				tc.name = "extra63"
			}
			if got["reason"] != tc.reason || !slices.Contains(got["files"].([]any), any(tc.name)) {
				t.Fatal(got)
			}
			h.Lock()
			defer h.Unlock()
			if h.requests != 0 {
				t.Fatal("uploaded before preflight")
			}
		})
	}
}

func TestWorktreeRemoveSnapshotSaveGuards(t *testing.T) {
	for _, outcome := range []string{nodeRemoveIgnoredFiles, nodeRemovePaneInUse, nodeRemoveSnapshotMismatch} {
		t.Run(outcome, func(t *testing.T) {
			f := newSnapshotRemoval(t)
			h := fakeSnapshotHK(t, f, "")
			writeWorktreeFile(t, f.dir, "note", "local")
			switch outcome {
			case nodeRemoveIgnoredFiles:
				nodeGit(t, f.dir, "config", "core.excludesFile", filepath.Join(f.root, "ignore"))
				writeWorktreeFile(t, f.root, "ignore", "*.ignored\n")
				writeWorktreeFile(t, f.dir, "cache.ignored", "local")
			case nodeRemovePaneInUse:
				f.herdr.panes = fmt.Sprintf(`{"result":{"panes":[{"pane_id":"w1:p9","cwd":%q,"agent_status":"idle"}]}}`, f.dir)
			case nodeRemoveSnapshotMismatch:
				writeWorktreeFile(t, f.dir, "code.cs", "changed")
			}
			f.check(t, outcome)
			h.Lock()
			defer h.Unlock()
			if h.requests != 0 {
				t.Fatal("uploaded before guards passed")
			}
		})
	}
}

func TestWorktreeRemoveSnapshotHiddenBeforeSave(t *testing.T) {
	f := newSnapshotRemoval(t)
	h := fakeSnapshotHK(t, f, "refused")
	nodeGit(t, f.dir, "update-index", "--assume-unchanged", "a.meta")
	writeWorktreeFile(t, f.dir, "a.meta", "edited")
	writeWorktreeFile(t, f.dir, "note", "local")
	f.check(t, nodeRemoveSnapshotMismatch, "a.meta")
	h.Lock()
	defer h.Unlock()
	if h.requests != 0 {
		t.Fatal("tracked mismatch reached hk")
	}
}

func TestWorktreeRemoveSnapshotRootSwap(t *testing.T) {
	f := newSnapshotRemoval(t)
	h := fakeSnapshotHK(t, f, "refused")
	writeWorktreeFile(t, f.dir, "note", "local")
	other := t.TempDir()
	writeWorktreeFile(t, other, "note", "unrelated")
	run := f.client.nodeGit
	swapped := false
	f.client.nodeGit = func(ctx context.Context, args ...string) ([]byte, error) {
		body, err := run(ctx, args...)
		if !swapped && slices.Contains(args, "--ignored") {
			swapped = true
			original := f.dir + ".original"
			if err := os.Rename(f.dir, original); err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() {
				if err := os.Remove(f.dir); err != nil {
					t.Error(err)
				}
				if err := os.Rename(original, f.dir); err != nil {
					t.Error(err)
				}
			})
			if err := os.Symlink(other, f.dir); err != nil {
				t.Fatal(err)
			}
		}
		return body, err
	}
	f.check(t, nodeRemoveWorktreeChanged)
	h.Lock()
	defer h.Unlock()
	if !swapped || h.requests != 0 {
		t.Fatal("checkout substitution must stop before upload")
	}
}

func TestWorktreeRemoveSnapshotInvalidPathReply(t *testing.T) {
	paths := []string{"x\x80", "x\x81", `"x\x80"`}
	for i := 0; i < 62; i++ {
		paths = append(paths, fmt.Sprintf("file-%d", i))
	}
	raw, err := json.Marshal(nodeUnsaved("too_many", paths...))
	if err != nil {
		t.Fatal(err)
	}
	body, valid := canonicalNodeCommandResult(nodeCommandWorktreeRemove, raw)
	var result nodeWorktreeRemoveResult
	if !valid || json.Unmarshal(body, &result) != nil || len(result.Files) != 65 || !slices.IsSorted(result.Files) || len(slices.Compact(result.Files)) != 65 {
		t.Fatal("hub lost distinct paths in refusal")
	}
}

func TestWorktreeRemoveSnapshotPaneScanChanges(t *testing.T) {
	for _, tc := range []string{"new credential", "newly excluded", "new ignored"} {
		t.Run(tc, func(t *testing.T) {
			f := newSnapshotRemoval(t)
			h := fakeSnapshotHK(t, f, "refused")
			writeWorktreeFile(t, f.dir, "note", "local")
			excludes := filepath.Join(f.root, "ignore")
			writeWorktreeFile(t, f.root, "ignore", "*.ignored\n")
			nodeGit(t, f.dir, "config", "core.excludesFile", excludes)
			changed := false
			f.client.nodeHerdr = func(ctx context.Context, argv ...string) ([]byte, error) {
				if !changed && slices.Contains(argv, "pane") && slices.Contains(argv, "list") {
					changed = true
					switch tc {
					case "new credential":
						writeWorktreeFile(t, f.dir, ".env", "fixture")
					case "newly excluded":
						writeWorktreeFile(t, f.root, "ignore", "note\n")
						writeWorktreeFile(t, f.dir, "note", "replacement")
					case "new ignored":
						writeWorktreeFile(t, f.dir, "late.ignored", "local")
					}
				}
				return f.herdr.run(ctx, argv...)
			}
			if tc == "new credential" {
				got := f.check(t, nodeRemoveUntrackedUnsaved, ".env")
				if got["reason"] != "changed_after_save" {
					t.Fatal(got)
				}
			} else {
				f.check(t, nodeRemoveIgnoredFiles)
			}
			h.Lock()
			defer h.Unlock()
			if !changed || h.requests != 0 {
				t.Fatalf("pane change=%t hk requests=%d", changed, h.requests)
			}
		})
	}
}
