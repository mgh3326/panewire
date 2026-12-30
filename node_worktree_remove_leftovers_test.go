package panewire

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"golang.org/x/sys/unix"
)

func TestWorktreeRemoveLeftoversValidation(t *testing.T) {
	_, server := t14Hub(t)
	sha := strings.Repeat("a", 40)
	for _, tc := range []struct {
		name, key string
		value     any
	}{
		{"null", "leftovers", nil},
		{"missing task", "task", nil},
		{"missing pull", "pull", nil},
		{"extra", "other", 1},
		{"zero task", "task", 0},
		{"negative task", "task", -1},
		{"fraction task", "task", 1.5},
		{"zero pull", "pull", 0},
		{"negative pull", "pull", -2},
		{"fraction pull", "pull", 2.5},
		{"detached", "detached", true},
		{"empty expendable", "expendable", []string{}},
		{"expendable", "expendable", []string{"*.meta"}},
		{"empty disposable", "disposable", []string{}},
		{"disposable", "disposable", []string{"scratch"}},
		{"snapshot", "snapshot", nodeRemoveSnapshot{Commit: sha, Ref: handoverSnapshotRef("sample", sha), Job: "sample", Task: 1}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			leftovers := map[string]any{"task": 1, "pull": 42}
			extra := map[string]any{"leftovers": leftovers}
			switch {
			case tc.key == "detached" || tc.key == "leftovers" || tc.key == "disposable" || tc.key == "expendable" || tc.key == "snapshot":
				extra[tc.key] = tc.value
			case tc.value == nil:
				delete(leftovers, tc.key)
			default:
				leftovers[tc.key] = tc.value
			}
			args := removeRequest(extra)
			if _, code := nodeRun(t, &HubClient{}, nodeCommandWorktreeRemove, args); code != "invalid_args" {
				t.Errorf("node code=%q, want invalid_args", code)
			}
			body := map[string]any{"op": nodeCommandWorktreeRemove, "args": args}
			if status, _, _ := t14HTTP(t, http.MethodPost, nodeCommandURL(server, "machine-a"), t14OperatorToken, body); status != http.StatusBadRequest {
				t.Errorf("hub status=%d, want 400", status)
			}
		})
	}
	raw, err := json.Marshal(removeRequest(map[string]any{"leftovers": nodeRemoveLeftovers{Task: 10, Pull: 99}}))
	if err != nil {
		t.Fatal(err)
	}
	decoded, ok := decodeNodeCommandArgs(nodeCommandWorktreeRemove, raw)
	if !ok {
		t.Fatalf("shared validator refused %s", raw)
	}
	if wait := hubNodeCommandWaitForArgs(nodeCommandWorktreeRemove, decoded); wait != 95*time.Second {
		t.Fatalf("hub wait for leftovers=%s, want 95s", wait)
	}
	plainRaw, _ := json.Marshal(removeRequest(nil))
	plainDecoded, _ := decodeNodeCommandArgs(nodeCommandWorktreeRemove, plainRaw)
	if wait := hubNodeCommandWaitForArgs(nodeCommandWorktreeRemove, plainDecoded); wait != hubNodeCommandWaitFor(nodeCommandWorktreeRemove) {
		t.Fatalf("hub wait for plain remove=%s, want %s", wait, hubNodeCommandWaitFor(nodeCommandWorktreeRemove))
	}
}

type leftoversFixture struct {
	*expendableFixture
	proof nodeRemoveLeftovers
}

func newLeftoversFixture(t *testing.T) *leftoversFixture {
	t.Helper()
	f := newExpendableFixture(t)
	f.client.nodeWorktreeProcessScan = func(context.Context, string) (bool, bool) { return false, true }
	f.client.jobsInboxRoot = t.TempDir()
	return &leftoversFixture{expendableFixture: f, proof: nodeRemoveLeftovers{Task: 1, Pull: 42}}
}

func (f *leftoversFixture) check(t *testing.T, want string, files ...any) map[string]any {
	t.Helper()
	args := f.removeArgs(f.dir, f.head, nil)
	args["leftovers"] = f.proof
	result, code := nodeRun(t, f.client, nodeCommandWorktreeRemove, args)
	if code != "" || result["outcome"] != want {
		t.Fatalf("got %v code=%q, want %s", result, code, want)
	}
	if want == nodeRemoveRemoved {
		f.requireRemoved(t, result)
	} else {
		if _, err := os.Stat(f.dir); err != nil || !strings.Contains(worktreeListing(t, f.nodeWorktreeFixture), f.dir) {
			t.Fatalf("lost checkout: %v", err)
		}
	}
	if len(files) > 0 && (!reflect.DeepEqual(result["files"], files) || result["files_total"] != float64(len(files))) {
		t.Fatalf("got %v, want files %v", result, files)
	}
	return result
}

func (f *leftoversFixture) indexBytes(t *testing.T) []byte {
	t.Helper()
	out := nodeGit(t, f.dir, "rev-parse", "--absolute-git-dir")
	idxPath := filepath.Join(strings.TrimSpace(out), "index")
	data, err := os.ReadFile(idxPath)
	if err != nil {
		t.Fatal(err)
	}
	return data
}

type leftoversHK struct {
	sync.Mutex
	requests    int
	attachments map[string][]byte
	documents   map[string]string
	types       map[string]string
	refs        map[string]string
	docJobs     map[string]string
}

func fakeLeftoversHK(t *testing.T, f *leftoversFixture, fault string) *leftoversHK {
	t.Helper()
	h := &leftoversHK{
		attachments: map[string][]byte{},
		documents:   map[string]string{},
		types:       map[string]string{},
		refs:        map[string]string{},
		docJobs:     map[string]string{},
	}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		h.Lock()
		defer h.Unlock()
		h.requests++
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
			if r.Header.Get("X-HK-Ref") != fmt.Sprintf("task:%d", f.proof.Task) {
				t.Errorf("wrong task ref %q", r.Header.Get("X-HK-Ref"))
			}
			switch fault {
			case "timeout":
				<-r.Context().Done()
				return
			case "refused", "secret_like_content":
				w.WriteHeader(http.StatusBadRequest)
				fmt.Fprintf(w, `{"error":%q}`, fault)
				return
			}
			sum := releaseArtifactBodyDigest(body)
			h.attachments[sum] = append([]byte(nil), body...)
			h.types[sum] = r.Header.Get("Content-Type")
			h.refs[sum] = r.Header.Get("X-HK-Ref")
			fmt.Fprintf(w, `{"attachment":{"sha256":%q,"size_bytes":%d}}`, sum, len(body))
		case r.Method == "GET" && strings.HasPrefix(r.URL.Path, "/v1/attachments/"):
			data, ok := h.attachments[filepath.Base(r.URL.Path)]
			if !ok {
				t.Error("unknown attachment")
				w.WriteHeader(http.StatusNotFound)
				return
			}
			if fault == "readback" {
				data = bytes.Repeat([]byte("x"), len(data))
			}
			w.Header().Set("Content-Type", "application/octet-stream")
			_, _ = w.Write(data)
		case r.Method == "PUT" && strings.HasPrefix(r.URL.Path, "/v1/documents/"):
			var doc struct {
				Key, Kind, Body, Job string
				Task                 int64 `json:"task_id"`
			}
			if json.Unmarshal(body, &doc) != nil || doc.Kind != "evidence" || doc.Task != f.proof.Task || doc.Key != strings.TrimPrefix(r.URL.Path, "/v1/documents/") {
				t.Error("wrong evidence metadata")
			}
			if fault == "doc_timeout" {
				<-r.Context().Done()
				return
			}
			if fault == "doc_secret" {
				w.WriteHeader(http.StatusBadRequest)
				io.WriteString(w, `{"error":"secret_like_content"}`)
				return
			}
			h.documents[doc.Key] = doc.Body
			h.docJobs[doc.Key] = doc.Job
			sum := digest(doc.Body)
			if fault == "document" {
				sum = digest("different")
			}
			fmt.Fprintf(w, `{"document":{"key":%q,"sha256":%q}}`, doc.Key, sum)
		default:
			t.Errorf("unexpected hk request: %s %s", r.Method, r.URL.Path)
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	t.Cleanup(server.Close)
	configured := writeHandoffkeepEnv(t, "HANDOFFKEEP_URL="+server.URL, "HANDOFFKEEP_TOKEN_SVC_PANEWIRE=node-fixture")
	writeWorktreeFile(t, f.root, "spawn.json", fmt.Sprintf(`{"enabled":true,"work_root":%q,"workspace":"sample","herdr_session":"test","handoffkeep_env":%q}`, f.workRoot, configured))
	t.Setenv("HANDOFFKEEP_URL", "http://127.0.0.1:1")
	t.Setenv("HANDOFFKEEP_TOKEN_SVC_PANEWIRE", "wrong")
	t.Setenv("HANDOFFKEEP_CF_ACCESS_CLIENT_ID", "")
	t.Setenv("HANDOFFKEEP_CF_ACCESS_CLIENT_SECRET", "")
	return h
}

func TestWorktreeRemoveLeftoversSaveAndRestore(t *testing.T) {
	f := newLeftoversFixture(t)
	h := fakeLeftoversHK(t, f, "")

	// Track a binary file on main so we can test a binary edit in the worktree.
	binBefore := []byte{0x00, 0x01, 0x02, 0x7f, 0xff, 'a', 'b', 'c', 0x00}
	if err := os.WriteFile(filepath.Join(f.clone, "blob.bin"), binBefore, 0644); err != nil {
		t.Fatal(err)
	}
	nodeGit(t, f.clone, "add", "blob.bin")
	nodeGit(t, f.clone, "commit", "-qm", "add binary")
	nodeGit(t, f.clone, "push", "-q", "origin", "main")
	nodeGit(t, f.dir, "merge", "--ff-only", "-q", "origin/main")
	f.head = strings.TrimSpace(nodeGit(t, f.dir, "rev-parse", "HEAD"))

	// 1. text edit
	writeWorktreeFile(t, f.dir, "code.cs", "edited secret-marker-text\n")
	// 2. binary edit
	binAfter := []byte{0x89, 'P', 'N', 'G', 0x00, 0xde, 0xad, 0xbe, 0xef}
	if err := os.WriteFile(filepath.Join(f.dir, "blob.bin"), binAfter, 0644); err != nil {
		t.Fatal(err)
	}
	// 3. deletion
	if err := os.Remove(filepath.Join(f.dir, "Assets/del.meta")); err != nil {
		t.Fatal(err)
	}
	// 4. rename (staged git mv)
	nodeGit(t, f.dir, "mv", "Assets/mod.meta", "Assets/renamed.meta")
	// 5. mode change
	if err := os.Chmod(filepath.Join(f.dir, "a.meta"), 0755); err != nil {
		t.Fatal(err)
	}
	// 6. executable new file
	writeWorktreeFile(t, f.dir, "run.sh", "#!/bin/sh\necho ok\n")
	if err := os.Chmod(filepath.Join(f.dir, "run.sh"), 0755); err != nil {
		t.Fatal(err)
	}
	// 7. empty new file
	writeWorktreeFile(t, f.dir, "empty.txt", "")
	// 8. new binary file hk refuses as attachment (.zip)
	zipBytes := []byte{'P', 'K', 0x03, 0x04, 0x14, 0x00, 0x00, 0x00, 0x08, 0x00, 0x42, 0x43}
	if err := os.WriteFile(filepath.Join(f.dir, "archive.zip"), zipBytes, 0644); err != nil {
		t.Fatal(err)
	}
	// 9. new symlink
	if err := os.Symlink("run.sh", filepath.Join(f.dir, "run-link")); err != nil {
		t.Fatal(err)
	}

	var logBuf bytes.Buffer
	origLogger := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&logBuf, &slog.HandlerOptions{Level: slog.LevelInfo})))
	t.Cleanup(func() { slog.SetDefault(origLogger) })

	result := f.check(t, nodeRemoveRemoved)

	if strings.Contains(logBuf.String(), "secret-marker-text") || strings.Contains(logBuf.String(), "archive.zip") {
		t.Fatalf("log leaked file content or path: %s", logBuf.String())
	}

	h.Lock()
	defer h.Unlock()
	if len(h.attachments) != 1 || len(h.documents) != 1 {
		t.Fatalf("attachments=%d documents=%d, want 1 and 1", len(h.attachments), len(h.documents))
	}
	key, _ := result["leftovers_document"].(string)
	body := h.documents[key]
	wantKey := fmt.Sprintf("worktree-leftovers/%d/sha256/%s", f.proof.Task, digest(body))
	if key != wantKey {
		t.Fatalf("key=%q want %q", key, wantKey)
	}
	var doc nodeLeftoversDocument
	if err := json.Unmarshal([]byte(body), &doc); err != nil {
		t.Fatal(err)
	}
	if doc.Version != 1 || doc.Task != f.proof.Task || doc.Pull != f.proof.Pull ||
		doc.Commit != f.head || doc.Branch != "job/engine" || doc.Patch == nil || doc.Job != "" {
		t.Fatalf("unexpected document: %+v", doc)
	}
	if h.types[doc.Patch.Attachment] != "text/plain" {
		t.Fatalf("attachment content-type=%q, want text/plain", h.types[doc.Patch.Attachment])
	}
	patchBytes := h.attachments[doc.Patch.Attachment]
	if releaseArtifactBodyDigest(patchBytes) != doc.Patch.SHA256 || int64(len(patchBytes)) != doc.Patch.Size {
		t.Fatal("stored patch digest or size mismatch")
	}

	// Verify documented restore steps in a fresh clone.
	fresh := filepath.Join(t.TempDir(), "fresh")
	nodeGit(t, t.TempDir(), "clone", "-q", f.origin, fresh)
	nodeGit(t, fresh, "checkout", "-q", doc.Commit)
	patchPath := filepath.Join(t.TempDir(), "leftovers.patch")
	if err := os.WriteFile(patchPath, patchBytes, 0600); err != nil {
		t.Fatal(err)
	}
	nodeGit(t, fresh, "apply", "--binary", patchPath)
	nodeGit(t, fresh, "add", "-A")
	restoredTree := strings.TrimSpace(nodeGit(t, fresh, "write-tree"))
	if restoredTree != doc.Tree {
		t.Fatalf("restored tree=%q, want %q", restoredTree, doc.Tree)
	}

	wantChanged := []string{"Assets/del.meta", "Assets/mod.meta", "Assets/renamed.meta", "a.meta", "archive.zip", "blob.bin", "code.cs", "empty.txt", "run-link", "run.sh"}
	if !reflect.DeepEqual(doc.Changed, wantChanged) || result["changed_total"] != float64(len(wantChanged)) {
		t.Fatalf("changed=%v total=%v, want %v", doc.Changed, result["changed_total"], wantChanged)
	}
}

func TestWorktreeRemoveLeftoversCleanFolder(t *testing.T) {
	f := newLeftoversFixture(t)
	h := fakeLeftoversHK(t, f, "")
	result := f.check(t, nodeRemoveRemoved)

	h.Lock()
	defer h.Unlock()
	if len(h.attachments) != 0 || len(h.documents) != 1 {
		t.Fatalf("attachments=%d documents=%d, want 0 and 1", len(h.attachments), len(h.documents))
	}
	key, _ := result["leftovers_document"].(string)
	var doc nodeLeftoversDocument
	if err := json.Unmarshal([]byte(h.documents[key]), &doc); err != nil {
		t.Fatal(err)
	}
	if doc.Patch != nil || len(doc.Changed) != 0 || doc.Changed == nil || result["patch"] != nil || !reflect.DeepEqual(result["changed"], []any{}) || result["changed_total"] != float64(0) {
		t.Fatalf("clean doc=%+v result=%v", doc, result)
	}
	headTree := strings.TrimSpace(nodeGit(t, f.clone, "rev-parse", doc.Commit+"^{tree}"))
	if doc.Tree != headTree {
		t.Fatalf("clean tree=%q want %q", doc.Tree, headTree)
	}
}

func TestWorktreeRemoveLeftoversRefusals(t *testing.T) {
	for _, tc := range []struct {
		name, reason string
		wantFiles    []any
		setup        func(t *testing.T, f *leftoversFixture)
	}{
		{
			name: "unmerged", reason: "unmerged", wantFiles: []any{"code.cs"},
			setup: func(t *testing.T, f *leftoversFixture) {
				nodeGit(t, f.dir, "checkout", "-qb", "side")
				writeWorktreeFile(t, f.dir, "code.cs", "side\n")
				nodeGit(t, f.dir, "commit", "-am", "side")
				nodeGit(t, f.dir, "checkout", "-q", "job/engine")
				writeWorktreeFile(t, f.dir, "code.cs", "engine\n")
				nodeGit(t, f.dir, "commit", "-am", "engine")
				f.head = strings.TrimSpace(nodeGit(t, f.dir, "rev-parse", "HEAD"))
				nodeGit(t, f.dir, "push", "-q", "origin", "job/engine")
				cmd := exec.Command("git", "-C", f.dir, "-c", "user.name=t", "-c", "user.email=t@example.invalid", "merge", "--no-commit", "side")
				if err := cmd.Run(); err == nil {
					t.Fatal("expected merge conflict")
				}
				if strings.TrimSpace(nodeGit(t, f.dir, "ls-files", "--unmerged")) == "" {
					t.Fatal("merge did not leave unmerged entries")
				}
			},
		},
		{
			name: "nested repository", reason: "submodule", wantFiles: []any{"nested"},
			setup: func(t *testing.T, f *leftoversFixture) {
				nested := filepath.Join(f.dir, "nested")
				if err := os.MkdirAll(nested, 0700); err != nil {
					t.Fatal(err)
				}
				nodeGit(t, nested, "init", "-q")
				writeWorktreeFile(t, nested, "file.txt", "nested\n")
			},
		},
		{
			name: "changed submodule", reason: "submodule", wantFiles: []any{"sub"},
			setup: func(t *testing.T, f *leftoversFixture) {
				subSrc := filepath.Join(f.root, "sub-src")
				if err := os.MkdirAll(subSrc, 0700); err != nil {
					t.Fatal(err)
				}
				nodeGit(t, subSrc, "init", "-q")
				nodeGit(t, subSrc, "config", "user.email", "t@example.invalid")
				nodeGit(t, subSrc, "config", "user.name", "t")
				writeWorktreeFile(t, subSrc, "s.txt", "v1\n")
				nodeGit(t, subSrc, "add", ".")
				nodeGit(t, subSrc, "commit", "-qm", "sub v1")
				nodeGit(t, f.dir, "-c", "protocol.file.allow=always", "submodule", "add", "-q", subSrc, "sub")
				nodeGit(t, f.dir, "commit", "-qm", "add sub")
				f.head = strings.TrimSpace(nodeGit(t, f.dir, "rev-parse", "HEAD"))
				nodeGit(t, f.dir, "push", "-q", "origin", "job/engine")
				writeWorktreeFile(t, filepath.Join(f.dir, "sub"), "s.txt", "dirty\n")
			},
		},
		{
			name: "filtered", reason: "filtered", wantFiles: []any{"model.bin"},
			setup: func(t *testing.T, f *leftoversFixture) {
				writeWorktreeFile(t, f.dir, ".gitattributes", "*.bin filter=lfs\n")
				nodeGit(t, f.dir, "add", ".gitattributes")
				nodeGit(t, f.dir, "commit", "-qm", "attrs")
				f.head = strings.TrimSpace(nodeGit(t, f.dir, "rev-parse", "HEAD"))
				nodeGit(t, f.dir, "push", "-q", "origin", "job/engine")
				writeWorktreeFile(t, f.dir, "model.bin", "local-bytes")
			},
		},
		{
			name: "staged differs", reason: "staged_differs", wantFiles: []any{"code.cs"},
			setup: func(t *testing.T, f *leftoversFixture) {
				writeWorktreeFile(t, f.dir, "code.cs", "staged\n")
				nodeGit(t, f.dir, "add", "code.cs")
				writeWorktreeFile(t, f.dir, "code.cs", "worktree\n")
			},
		},
		{
			name: "credential name new", reason: "credential_name", wantFiles: []any{"sub/.ENV.local"},
			setup: func(t *testing.T, f *leftoversFixture) {
				writeWorktreeFile(t, f.dir, "sub/.ENV.local", "SECRET=value\n")
			},
		},
		{
			name: "credential name tracked", reason: "credential_name", wantFiles: []any{"auth.json"},
			setup: func(t *testing.T, f *leftoversFixture) {
				writeWorktreeFile(t, f.dir, "auth.json", "old\n")
				nodeGit(t, f.dir, "add", "auth.json")
				nodeGit(t, f.dir, "commit", "-qm", "add auth")
				f.head = strings.TrimSpace(nodeGit(t, f.dir, "rev-parse", "HEAD"))
				nodeGit(t, f.dir, "push", "-q", "origin", "job/engine")
				writeWorktreeFile(t, f.dir, "auth.json", "new\n")
			},
		},
		{
			name: "not regular fifo", reason: "not_regular", wantFiles: []any{"pipe"},
			setup: func(t *testing.T, f *leftoversFixture) {
				if err := unix.Mkfifo(filepath.Join(f.dir, "pipe"), 0600); err != nil {
					t.Fatal(err)
				}
			},
		},
		{
			name: "unreadable new", reason: "unreadable", wantFiles: []any{"private"},
			setup: func(t *testing.T, f *leftoversFixture) {
				if os.Geteuid() == 0 {
					t.Skip("root bypasses file read permission")
				}
				writeWorktreeFile(t, f.dir, "private", "nope")
				if err := os.Chmod(filepath.Join(f.dir, "private"), 0); err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() { _ = os.Chmod(filepath.Join(f.dir, "private"), 0600) })
			},
		},
		{
			name: "unreadable tracked", reason: "unreadable", wantFiles: []any{"code.cs"},
			setup: func(t *testing.T, f *leftoversFixture) {
				if os.Geteuid() == 0 {
					t.Skip("root bypasses file read permission")
				}
				if err := os.Chmod(filepath.Join(f.dir, "code.cs"), 0); err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() { _ = os.Chmod(filepath.Join(f.dir, "code.cs"), 0600) })
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newLeftoversFixture(t)
			h := fakeLeftoversHK(t, f, "")
			tc.setup(t, f)

			var logBuf bytes.Buffer
			origLogger := slog.Default()
			slog.SetDefault(slog.New(slog.NewTextHandler(&logBuf, &slog.HandlerOptions{Level: slog.LevelInfo})))
			t.Cleanup(func() { slog.SetDefault(origLogger) })

			statusBefore := nodeGit(t, f.dir, "--no-optional-locks", "status", "--porcelain=v2", "-z", "--untracked-files=all")
			indexBefore := f.indexBytes(t)

			got := f.check(t, nodeRemoveLeftoversUnsaved, tc.wantFiles...)
			if got["reason"] != tc.reason {
				t.Fatalf("reason=%v, want %s (full=%v)", got["reason"], tc.reason, got)
			}

			statusAfter := nodeGit(t, f.dir, "--no-optional-locks", "status", "--porcelain=v2", "-z", "--untracked-files=all")
			indexAfter := f.indexBytes(t)
			if statusAfter != statusBefore || !bytes.Equal(indexAfter, indexBefore) {
				t.Fatalf("refusal modified status or index")
			}

			h.Lock()
			reqs := h.requests
			h.Unlock()
			if reqs != 0 {
				t.Fatalf("rule 4 refusal sent %d requests to hk", reqs)
			}
			if tc.reason == "credential_name" {
				for _, p := range tc.wantFiles {
					if strings.Contains(logBuf.String(), p.(string)) {
						t.Fatalf("log leaked credential path %q: %s", p, logBuf.String())
					}
				}
			}
		})
	}
}

func TestWorktreeRemoveLeftoversUnpushedKept(t *testing.T) {
	f := newLeftoversFixture(t)
	h := fakeLeftoversHK(t, f, "")
	writeWorktreeFile(t, f.dir, "local.txt", "commit me\n")
	nodeGit(t, f.dir, "add", "local.txt")
	nodeGit(t, f.dir, "commit", "-qm", "local only")
	f.head = strings.TrimSpace(nodeGit(t, f.dir, "rev-parse", "HEAD"))
	f.check(t, nodeRemoveUnmerged)
	h.Lock()
	defer h.Unlock()
	if h.requests != 0 {
		t.Fatalf("unpushed commit sent %d hk requests", h.requests)
	}
}

func TestWorktreeRemoveLeftoversSaveFailures(t *testing.T) {
	for _, tc := range []struct {
		fault, want string
	}{
		{"refused", "save_failed"},
		{"readback", "save_failed"},
		{"document", "save_failed"},
		{"timeout", "save_failed"},
		{"doc_timeout", "save_failed"},
		{"secret_like_content", "secret_like_content"},
		{"doc_secret", "secret_like_content"},
	} {
		t.Run(tc.fault, func(t *testing.T) {
			f := newLeftoversFixture(t)
			fakeLeftoversHK(t, f, tc.fault)
			writeWorktreeFile(t, f.dir, "code.cs", "edited\n")
			if tc.fault == "timeout" || tc.fault == "doc_timeout" {
				f.client.nodeLeftoversSaveTimeout = 50 * time.Millisecond
			}
			got := f.check(t, nodeRemoveLeftoversUnsaved, "code.cs")
			if got["reason"] != tc.want {
				t.Fatalf("got %v, want reason %s", got, tc.want)
			}
		})
	}
}

func TestWorktreeRemoveLeftoversTooLarge(t *testing.T) {
	var w nodeLeftoversBoundedWriter
	w.limit = 16
	if _, err := w.Write([]byte("1234567890123456")); err != nil {
		t.Fatal(err)
	}
	if _, err := w.Write([]byte("x")); err != errLeftoversTooLarge || !w.overflow {
		t.Fatalf("err=%v overflow=%v, want errLeftoversTooLarge", err, w.overflow)
	}
}

func TestWorktreeRemoveLeftoversPatchMismatch(t *testing.T) {
	// Wrap git on PATH so only `apply --cached --binary` is a no-op exit 0,
	// proving that the node compares the tree rebuilt from the read-back patch
	// against the worktree tree (removing that check turns this test red).
	realGit, err := exec.LookPath("git")
	if err != nil {
		t.Fatal(err)
	}
	binDir := t.TempDir()
	shim := filepath.Join(binDir, "git")
	script := fmt.Sprintf("#!/bin/sh\ncase \"$*\" in *\"apply --cached --binary\"*) cat >/dev/null; exit 0;; esac\nexec %q \"$@\"\n", realGit)
	if err := os.WriteFile(shim, []byte(script), 0755); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PATH", binDir+string(os.PathListSeparator)+os.Getenv("PATH"))

	f := newLeftoversFixture(t)
	fakeLeftoversHK(t, f, "")
	writeWorktreeFile(t, f.dir, "code.cs", "edited\n")
	got := f.check(t, nodeRemoveLeftoversUnsaved, "code.cs")
	if got["reason"] != "patch_mismatch" {
		t.Fatalf("got %v, want patch_mismatch", got)
	}
}

func TestWorktreeRemoveLeftoversChangedAfterSave(t *testing.T) {
	for _, tc := range []string{"edit", "add", "delete", "chmod", "in-place"} {
		t.Run(tc, func(t *testing.T) {
			f := newLeftoversFixture(t)
			fakeLeftoversHK(t, f, "")
			writeWorktreeFile(t, f.dir, "note.txt", "before\n")
			name := "note.txt"
			if tc == "add" {
				name = "late.txt"
			}
			f.client.nodeWorktreeHoldRename = func(from int, src string, to int, dst string) error {
				if src == filepath.Base(f.dir) {
					switch tc {
					case "edit", "add", "in-place":
						writeWorktreeFile(t, f.dir, name, "after\n")
					case "delete":
						if err := os.Remove(filepath.Join(f.dir, name)); err != nil {
							t.Fatal(err)
						}
					case "chmod":
						if err := os.Chmod(filepath.Join(f.dir, name), 0755); err != nil {
							t.Fatal(err)
						}
					}
					if tc == "in-place" {
						return unix.EXDEV
					}
				}
				return unix.Renameat(from, src, to, dst)
			}
			got := f.check(t, nodeRemoveLeftoversUnsaved, name)
			if got["reason"] != "changed_after_save" {
				t.Fatalf("got %v, want changed_after_save", got)
			}
		})
	}
}

func TestWorktreeRemoveLeftoversRunTimeout(t *testing.T) {
	f := newLeftoversFixture(t)
	fakeLeftoversHK(t, f, "timeout")
	writeWorktreeFile(t, f.dir, "code.cs", "edited\n")
	f.client.nodeLeftoversRunTimeout = 80 * time.Millisecond
	f.client.nodeLeftoversSaveTimeout = 5 * time.Second
	start := time.Now()
	got := f.check(t, nodeRemoveLeftoversUnsaved)
	elapsed := time.Since(start)
	if got["reason"] != "save_failed" {
		t.Fatalf("got %v, want save_failed", got)
	}
	if elapsed > 3*time.Second {
		t.Fatalf("run timeout took %s, expected fast bound", elapsed)
	}
}

func TestWorktreeRemoveLeftoversLedgerJob(t *testing.T) {
	writeSpawnEvent := func(t *testing.T, inbox, jobID, cwd string, ts time.Time) {
		t.Helper()
		dir := filepath.Join(inbox, "jobs", jobID, "events")
		if err := os.MkdirAll(dir, 0700); err != nil {
			t.Fatal(err)
		}
		ev := map[string]any{
			"kind":       "job.spawned",
			"created_at": ts.UTC().Format(time.RFC3339Nano),
			"payload":    map[string]any{"cwd": cwd},
		}
		data, err := json.Marshal(ev)
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dir, "0001-job.spawned.json"), data, 0600); err != nil {
			t.Fatal(err)
		}
	}

	t.Run("two jobs picks newer and ignores future", func(t *testing.T) {
		f := newLeftoversFixture(t)
		h := fakeLeftoversHK(t, f, "")
		now := time.Date(2026, 12, 30, 12, 0, 0, 0, time.UTC)
		f.client.now = func() time.Time { return now }
		writeSpawnEvent(t, f.client.jobsInboxRoot, "job-old", f.dir, now.Add(-2*time.Hour))
		writeSpawnEvent(t, f.client.jobsInboxRoot, "job-new", f.dir, now.Add(-1*time.Hour))
		writeSpawnEvent(t, f.client.jobsInboxRoot, "job-future", f.dir, now.Add(time.Minute))
		writeSpawnEvent(t, f.client.jobsInboxRoot, "job-other", t.TempDir(), now.Add(-30*time.Minute))
		writeWorktreeFile(t, f.dir, "code.cs", "edited\n")
		result := f.check(t, nodeRemoveRemoved)
		if result["job"] != "job-new" {
			t.Fatalf("job=%v, want job-new", result["job"])
		}
		h.Lock()
		defer h.Unlock()
		key, _ := result["leftovers_document"].(string)
		var doc nodeLeftoversDocument
		if err := json.Unmarshal([]byte(h.documents[key]), &doc); err != nil {
			t.Fatal(err)
		}
		if doc.Job != "job-new" || h.docJobs[key] != "job-new" {
			t.Fatalf("doc.Job=%q hk job=%q, want job-new", doc.Job, h.docJobs[key])
		}
	})

	t.Run("no matching job omits job", func(t *testing.T) {
		f := newLeftoversFixture(t)
		h := fakeLeftoversHK(t, f, "")
		result := f.check(t, nodeRemoveRemoved)
		if _, exists := result["job"]; exists {
			t.Fatalf("unexpected job in result: %v", result)
		}
		h.Lock()
		defer h.Unlock()
		key, _ := result["leftovers_document"].(string)
		if strings.Contains(h.documents[key], `"job"`) {
			t.Fatalf("unexpected job in document: %s", h.documents[key])
		}
	})
}

func TestWorktreeRemoveLeftoversProcessScansAndInPlace(t *testing.T) {
	t.Run("process in use blocks before hk", func(t *testing.T) {
		f := newLeftoversFixture(t)
		h := fakeLeftoversHK(t, f, "")
		f.client.nodeWorktreeProcessScan = func(context.Context, string) (bool, bool) { return true, true }
		writeWorktreeFile(t, f.dir, "code.cs", "edited\n")
		f.check(t, nodeRemoveProcessInUse)
		h.Lock()
		defer h.Unlock()
		if h.requests != 0 {
			t.Fatalf("sent %d hk requests", h.requests)
		}
	})

	t.Run("exdev with edits never forces or returns dirty", func(t *testing.T) {
		f := newLeftoversFixture(t)
		fakeLeftoversHK(t, f, "")
		writeWorktreeFile(t, f.dir, "code.cs", "edited\n")
		f.client.nodeWorktreeHoldRename = func(int, string, int, string) error { return unix.EXDEV }
		got := f.check(t, nodeRemoveLeftoversUnsaved, "code.cs")
		if got["reason"] != "save_failed" {
			t.Fatalf("got %v, want save_failed", got)
		}
	})

	t.Run("exdev clean removes with document", func(t *testing.T) {
		f := newLeftoversFixture(t)
		fakeLeftoversHK(t, f, "")
		f.client.nodeWorktreeHoldRename = func(int, string, int, string) error { return unix.EXDEV }
		result := f.check(t, nodeRemoveRemoved)
		if result["leftovers_document"] == "" || !reflect.DeepEqual(result["changed"], []any{}) {
			t.Fatalf("unexpected result: %v", result)
		}
	})
}

func TestWorktreeRemoveLeftoversResultValidation(t *testing.T) {
	tree := `"worktree":{"path":"/w","branch":"b","head":"` + strings.Repeat("a", 40) + `","origin_url":"u","common":"/c"}`
	sha := strings.Repeat("b", 64)
	key := `"worktree-leftovers/12/sha256/` + sha + `"`
	patch := `{"sha256":"` + sha + `","attachment":"` + sha + `","size":10}`
	for _, tc := range []struct {
		body string
		want bool
	}{
		{`{"outcome":"removed",` + tree + `,"leftovers_document":` + key + `,"changed":[],"changed_total":0}`, true},
		{`{"outcome":"removed",` + tree + `,"leftovers_document":` + key + `,"patch":` + patch + `,"changed":["a"],"changed_total":1,"job":"job-1"}`, true},
		{`{"outcome":"removed",` + tree + `,"leftovers_document":` + key + `,"patch":` + patch + `,"changed":[],"changed_total":0}`, false},
		{`{"outcome":"removed",` + tree + `,"leftovers_document":` + key + `,"changed":["a"],"changed_total":1}`, false},
		{`{"outcome":"removed",` + tree + `,"leftovers_document":"worktree-leftovers/0/sha256/` + sha + `","changed":[],"changed_total":0}`, false},
		{`{"outcome":"removed",` + tree + `,"leftovers_document":` + key + `,"changed":[],"changed_total":0,"job":"../bad"}`, false},
		{`{"outcome":"leftovers-unsaved","worktree":null,"reason":"save_failed","files_total":0}`, true},
		{`{"outcome":"leftovers-unsaved","worktree":null,"reason":"credential_name","files":[".env"],"files_total":1,"job":"job-1"}`, true},
		{`{"outcome":"leftovers-unsaved","worktree":null,"reason":"credential_name","files_total":0}`, false},
		{`{"outcome":"leftovers-unsaved","worktree":null,"reason":"bogus","files_total":0}`, false},
		{`{"outcome":"leftovers-unsaved","worktree":null,"reason":"save_failed","files_total":0,"leftovers_document":` + key + `}`, false},
		{`{"outcome":"removed",` + tree + `,"patch":` + patch + `}`, false},
	} {
		_, ok := canonicalNodeCommandResult(nodeCommandWorktreeRemove, []byte(tc.body))
		if ok != tc.want {
			t.Errorf("valid=%v want %v for %s", ok, tc.want, tc.body)
		}
	}
}
