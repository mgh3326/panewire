package panewire

import (
	"bytes"
	"context"
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"sort"
	"strings"
	"testing"
	"time"
)

func TestNodeWorktreeList(t *testing.T) {
	root, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	main := filepath.Join(root, "main")
	if err := os.Mkdir(main, 0755); err != nil {
		t.Fatal(err)
	}
	git := func(args ...string) []byte {
		t.Helper()
		cmd := exec.Command("git", args...)
		out, err := cmd.CombinedOutput()
		if err != nil {
			t.Fatalf("git %v: %v: %s", args, err, out)
		}
		return out
	}
	git("init", main)
	git("-C", main, "config", "user.email", "fixture@example.invalid")
	git("-C", main, "config", "user.name", "fixture")
	if err := os.WriteFile(filepath.Join(main, "tracked"), []byte("base"), 0644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(main, ".gitignore"), []byte("ignored\n"), 0644); err != nil {
		t.Fatal(err)
	}
	git("-C", main, "add", ".")
	git("-C", main, "commit", "-m", "fixture")
	paths := []string{main}
	for _, name := range []string{"dirty", "extra", "detached", "missing"} {
		p := filepath.Join(root, name)
		paths = append(paths, p)
		git("-C", main, "worktree", "add", "--detach", p)
	}
	for _, file := range []string{filepath.Join(root, "dirty", "tracked"), filepath.Join(root, "extra", "untracked"), filepath.Join(root, "extra", "ignored")} {
		if err := os.WriteFile(file, []byte("changed"), 0644); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.RemoveAll(filepath.Join(root, "missing")); err != nil {
		t.Fatal(err)
	}
	before := git("-C", main, "worktree", "list", "--porcelain")
	mtimes := map[string]int64{}
	heads := map[string]string{}
	for _, p := range paths[:4] {
		index := strings.TrimSpace(string(git("-C", p, "rev-parse", "--path-format=absolute", "--git-path", "index")))
		info, err := os.Stat(index)
		if err != nil {
			t.Fatal(err)
		}
		mtimes[p] = info.ModTime().UnixNano()
		heads[p] = string(git("-C", p, "rev-parse", "HEAD"))
	}
	client := &HubClient{}
	cursor := ""
	var got []string
	for page := 0; page < 3; page++ {
		result, code := nodeRun(t, client, nodeCommandWorktreeList, map[string]any{"common": main, "cursor": cursor, "limit": 2})
		if code != "" {
			t.Fatal(code)
		}
		if result["total"] != float64(5) {
			t.Fatal(result)
		}
		for _, v := range result["worktrees"].([]any) {
			row := v.(map[string]any)
			p := row["path"].(string)
			got = append(got, p)
			status := row["status"].(map[string]any)
			switch filepath.Base(p) {
			case "dirty":
				if status["dirty"] != true {
					t.Fatal(row)
				}
			case "extra":
				if status["untracked"] != float64(1) || status["ignored"] != float64(1) {
					t.Fatal(row)
				}
			case "missing":
				if status["error"] == nil {
					t.Fatal(row)
				}
			case "detached":
				if row["detached"] != true || row["branch"] != "" {
					t.Fatal(row)
				}
			case "main":
				if status["dirty"] != false || row["branch"] == "" || row["head"] == "" || row["detached"] != false {
					t.Fatal(row)
				}
			}
		}
		cursor = result["next_cursor"].(string)
		if page < 2 && cursor == "" || page == 2 && cursor != "" {
			t.Fatal(result)
		}
	}
	sort.Strings(paths)
	if strings.Join(got, "\n") != strings.Join(paths, "\n") {
		t.Fatalf("got %v want %v", got, paths)
	}
	result, _ := nodeRun(t, client, nodeCommandWorktreeList, map[string]any{"common": main, "limit": 2})
	stale := result["next_cursor"].(string)
	if _, code := nodeRun(t, client, nodeCommandWorktreeList, map[string]any{"common": main, "cursor": "forged"}); code != "invalid_args" {
		t.Fatal(code)
	}
	git("-C", main, "worktree", "add", "--detach", filepath.Join(root, "new"))
	if _, code := nodeRun(t, client, nodeCommandWorktreeList, map[string]any{"common": main, "cursor": stale}); code != "invalid_args" {
		t.Fatal(code)
	}
	git("-C", main, "worktree", "remove", filepath.Join(root, "new"))
	if after := git("-C", main, "worktree", "list", "--porcelain"); !bytes.Equal(before, after) {
		t.Fatalf("worktree list changed")
	}
	for p, mtime := range mtimes {
		index := strings.TrimSpace(string(git("-C", p, "rev-parse", "--path-format=absolute", "--git-path", "index")))
		info, err := os.Stat(index)
		if err != nil || info.ModTime().UnixNano() != mtime || heads[p] != string(git("-C", p, "rev-parse", "HEAD")) {
			t.Fatalf("changed %s", p)
		}
	}
	for _, raw := range []string{`{"common":"relative"}`, `{"common":"/tmp","unknown":1}`, `{"common":"/tmp","limit":0}`, `{"common":"/tmp","limit":null}`} {
		if _, ok := decodeNodeCommandArgs(nodeCommandWorktreeList, json.RawMessage(raw)); ok {
			t.Fatal(raw)
		}
	}
}

func TestNodeWorktreeListPageSize(t *testing.T) {
	root, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	// The fixture is a main checkout (a .git entry), so the common-dir check passes.
	if err := os.Mkdir(filepath.Join(root, ".git"), 0755); err != nil {
		t.Fatal(err)
	}
	var listing strings.Builder
	for i := 0; i < 40; i++ {
		p := root
		for j := 0; j < 4; j++ {
			p = filepath.Join(p, strings.Repeat(string(rune('a'+j)), 180))
		}
		p = filepath.Join(p, strings.Repeat("x", 100)+string(rune('A'+i)))
		if err := os.MkdirAll(p, 0755); err != nil {
			t.Fatal(err)
		}
		listing.WriteString("worktree " + p + "\x00HEAD abc\x00detached\x00\x00")
	}
	runner := func(_ context.Context, args ...string) ([]byte, error) {
		if strings.Contains(strings.Join(args, " "), "worktree list") {
			return []byte(listing.String()), nil
		}
		return nil, nil
	}
	limit := 100
	result, code := nodeWorktreeList(t.Context(), runner, nodeWorktreeListArgs{Common: root, Limit: &limit})
	if code != "" {
		t.Fatal(code)
	}
	page := result.(nodeWorktreeListResult)
	encoded, _ := json.Marshal(page)
	if len(encoded) > nodeCommandMaxResultBytes || page.NextCursor == "" || len(page.Worktrees) >= 40 {
		t.Fatalf("size=%d page=%d cursor=%q", len(encoded), len(page.Worktrees), page.NextCursor)
	}
	result, code = nodeWorktreeList(t.Context(), runner, nodeWorktreeListArgs{Common: root, Limit: &limit, Cursor: page.NextCursor})
	if code != "" || len(result.(nodeWorktreeListResult).Worktrees)+len(page.Worktrees) != 40 {
		t.Fatal(code, result)
	}
}

func TestNodeWorktreeListScope(t *testing.T) {
	_, server := pw2Hub(t, map[string]string{"inspect": "node.command:worktree.inspect@node-a", "other": "node.command:worktree.inspect@node-b"}, "", nil)
	for _, tc := range []struct {
		id   string
		want int
	}{{"inspect", 503}, {"other", 403}} {
		caller := pw2Caller{id: tc.id, token: pw2ServiceToken(tc.id)}
		status, body := caller.do(t, server, "POST", "/v1/nodes/node-a/command", `{"op":"worktree.list","args":{"common":"/tmp"}}`)
		if status != tc.want {
			t.Fatalf("%s: %d %s", tc.id, status, body)
		}
	}
}

func TestNodeWorktreeListCLICollect(t *testing.T) {
	calls := 0
	call := func(args nodeWorktreeListArgs) (nodeWorktreeListResult, error) {
		calls++
		if args.Common != "/repo" {
			t.Fatal(args)
		}
		switch args.Cursor {
		case "":
			return nodeWorktreeListResult{Worktrees: []nodeListedWorktree{{Path: "/a"}}, NextCursor: "next"}, nil
		case "next":
			return nodeWorktreeListResult{Worktrees: []nodeListedWorktree{{Path: "/b"}}}, nil
		default:
			t.Fatal(args)
			return nodeWorktreeListResult{}, nil
		}
	}
	rows, err := collectNodeWorktrees("/repo", true, call)
	if err != nil || calls != 2 || len(rows) != 2 || rows[1].Path != "/b" {
		t.Fatal(rows, calls, err)
	}
	calls = 0
	rows, err = collectNodeWorktrees("/repo", false, call)
	if err != nil || calls != 1 || len(rows) != 1 {
		t.Fatal(rows, calls, err)
	}
}

func TestNodeWorktreeListSymlink(t *testing.T) {
	root, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	link := filepath.Join(root, "link")
	if err := os.Symlink(root, link); err != nil {
		t.Fatal(err)
	}
	called := false
	status := nodeListStatus(t.Context(), func(context.Context, ...string) ([]byte, error) { called = true; return nil, nil }, link)
	if called || status.Error == "" {
		t.Fatal(status, called)
	}
}

// TestNodeWorktreeListCommonDirMissing: a common dir that is absent or is not a
// Git directory answers invalid_args with detail common_dir_missing and never
// starts git; a real repository whose git call fails stays herdr_failed.
func TestNodeWorktreeListCommonDirMissing(t *testing.T) {
	root, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	calls := 0
	runner := func(_ context.Context, args ...string) ([]byte, error) {
		calls++
		return nil, os.ErrInvalid
	}
	empty := filepath.Join(root, "empty")
	if err := os.Mkdir(empty, 0755); err != nil {
		t.Fatal(err)
	}
	for _, common := range []string{filepath.Join(root, "missing"), empty} {
		result, code := nodeWorktreeList(t.Context(), runner, nodeWorktreeListArgs{Common: common})
		if code != "invalid_args" || result != "common_dir_missing" {
			t.Fatalf("%s: result=%v code=%q", common, result, code)
		}
	}
	if calls != 0 {
		t.Fatalf("git ran %d times for a path that is not a repository", calls)
	}
	main := filepath.Join(root, "main")
	if out, err := exec.Command("git", "init", main).CombinedOutput(); err != nil {
		t.Fatalf("git init: %v: %s", err, out)
	}
	if _, code := nodeWorktreeList(t.Context(), runner, nodeWorktreeListArgs{Common: main}); code != "herdr_failed" || calls != 1 {
		t.Fatalf("real repository with failing git: code=%q calls=%d", code, calls)
	}
}

// TestHubNodeCommandWorktreeListDetailAccepted: the hub keeps the node's
// common_dir_missing detail for worktree.list invalid_args, and still refuses a
// detail on any other invalid_args.
func TestHubNodeCommandWorktreeListDetailAccepted(t *testing.T) {
	reply := func(op, code string) []byte {
		encoded, _ := json.Marshal(map[string]any{"type": "node.command.result", "request_id": newHubNodeCommandID(), "op": op, "error": code, "detail": "common_dir_missing"})
		return encoded
	}
	result, ok := parseHubNodeCommandResult(reply(nodeCommandWorktreeList, "invalid_args"))
	if !ok || result.Detail != "common_dir_missing" {
		t.Fatalf("worktree.list invalid_args detail: ok=%v detail=%q", ok, result.Detail)
	}
	if _, ok := parseHubNodeCommandResult(reply(nodeCommandPaneRead, "invalid_args")); ok {
		t.Fatal("detail on another op's invalid_args must be refused")
	}
}

func TestNodeWorktreeListSlowStatus(t *testing.T) {
	path, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(filepath.Join(path, ".git"), 0700); err != nil {
		t.Fatal(err)
	}
	git := func(ctx context.Context, args ...string) ([]byte, error) {
		if args[3] == "worktree" {
			return []byte("worktree " + path + "\x00\x00"), nil
		}
		// A slow status on a loaded Mac: the old 500 ms budget killed this scan
		// and left it queued in uninterruptible I/O.
		timer := time.NewTimer(1200 * time.Millisecond)
		defer timer.Stop()
		select {
		case <-timer.C:
			return []byte("? new\x00! ignored/\x00"), nil
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	result, code := nodeWorktreeList(t.Context(), git, nodeWorktreeListArgs{Common: path})
	page, ok := result.(nodeWorktreeListResult)
	want := nodeWorktreeStatus{Dirty: true, Untracked: 1, Ignored: 1}
	if code != "" || !ok || len(page.Worktrees) != 1 || page.Worktrees[0].Status != want {
		t.Fatalf("code=%q result=%+v, want one worktree with status %+v", code, result, want)
	}
}

// TestNodeWorktreeListStatusProbeUsesIgnored: the single status probe must
// carry --ignored so the row reports Git's collapsed ignored count and the
// probe's output stays bounded. A separate ls-files probe emitted one entry per
// file below an ignored tree and changed the count under
// status.showUntrackedFiles=no.
func TestNodeWorktreeListStatusProbeUsesIgnored(t *testing.T) {
	path, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(filepath.Join(path, ".git"), 0700); err != nil {
		t.Fatal(err)
	}
	var statusArgs []string
	git := func(_ context.Context, args ...string) ([]byte, error) {
		switch args[3] {
		case "worktree":
			return []byte("worktree " + path + "\x00\x00"), nil
		case "status":
			statusArgs = args
			return []byte("! build/\x00"), nil
		}
		return nil, os.ErrInvalid
	}
	result, code := nodeWorktreeList(t.Context(), git, nodeWorktreeListArgs{Common: path})
	page, ok := result.(nodeWorktreeListResult)
	want := nodeWorktreeStatus{Ignored: 1}
	if code != "" || !ok || len(page.Worktrees) != 1 || page.Worktrees[0].Status != want {
		t.Fatalf("code=%q result=%+v, want one worktree with status %+v", code, result, want)
	}
	if !slices.Contains(statusArgs, "--ignored") {
		t.Fatalf("status probe lost the ignored scan: %v", statusArgs)
	}
}

// TestNodeWorktreeListHonorsStatusShowUntrackedFiles: the row's ignored count
// must follow the same config as git status, which reports no ignored entries
// when status.showUntrackedFiles is no.
func TestNodeWorktreeListHonorsStatusShowUntrackedFiles(t *testing.T) {
	root, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	runGit := func(args ...string) {
		t.Helper()
		if out, err := exec.Command("git", append([]string{"-C", root}, args...)...).CombinedOutput(); err != nil {
			t.Fatalf("git %v: %v: %s", args, err, out)
		}
	}
	runGit("init", ".")
	runGit("config", "user.email", "fixture@example.invalid")
	runGit("config", "user.name", "fixture")
	runGit("config", "status.showUntrackedFiles", "no")
	if err := os.WriteFile(filepath.Join(root, ".gitignore"), []byte("*.o\n"), 0644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(root, "built.o"), []byte("x"), 0644); err != nil {
		t.Fatal(err)
	}
	runGit("add", ".gitignore")
	runGit("commit", "-m", "fixture")
	client := &HubClient{}
	result, code := nodeWorktreeList(t.Context(), client.nodeGitRunner(), nodeWorktreeListArgs{Common: root})
	page, ok := result.(nodeWorktreeListResult)
	if code != "" || !ok || len(page.Worktrees) != 1 || page.Worktrees[0].Status != (nodeWorktreeStatus{}) {
		t.Fatalf("code=%q result=%+v, want a clean row with no ignored entries", code, result)
	}
}

func TestNodeWorktreeListReturnsCursorWhenStatusConsumesPageBudget(t *testing.T) {
	path, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{".git", "first", "second"} {
		if err := os.Mkdir(filepath.Join(path, name), 0700); err != nil {
			t.Fatal(err)
		}
	}

	first := filepath.Join(path, "first")
	second := filepath.Join(path, "second")
	firstPage := true
	git := func(ctx context.Context, args ...string) ([]byte, error) {
		if args[3] == "worktree" {
			return []byte("worktree " + first + "\x00\x00worktree " + second + "\x00\x00"), nil
		}
		if firstPage {
			if args[2] == second {
				t.Fatal("second probe started without its full budget")
			}
			// Simulate a first probe that leaves less than 500 ms on the page.
			timer := time.NewTimer(350 * time.Millisecond)
			defer timer.Stop()
			select {
			case <-timer.C:
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		}
		return nil, nil
	}

	ctx, cancel := context.WithTimeout(t.Context(), nodeWorktreePageReplyBudget+nodeWorktreeStatusBudget+150*time.Millisecond)
	defer cancel()
	result, code := nodeWorktreeList(ctx, git, nodeWorktreeListArgs{Common: path})
	page, ok := result.(nodeWorktreeListResult)
	if code != "" || !ok || page.Total != 2 || len(page.Worktrees) != 1 ||
		page.Worktrees[0].Path != first || page.Worktrees[0].Status.Error != "" || page.NextCursor == "" {
		t.Fatalf("code=%q result=%+v, want first row and a cursor at the next row", code, result)
	}

	firstPage = false
	result, code = nodeWorktreeList(t.Context(), git, nodeWorktreeListArgs{Common: path, Cursor: page.NextCursor})
	page, ok = result.(nodeWorktreeListResult)
	if code != "" || !ok || page.Total != 2 || len(page.Worktrees) != 1 ||
		page.Worktrees[0].Path != second || page.Worktrees[0].Status.Error != "" || page.NextCursor != "" {
		t.Fatalf("code=%q result=%+v, want second row and no further cursor", code, result)
	}
}

func TestNodeWorktreeListProbeDeadlineReturnsRowError(t *testing.T) {
	path, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(filepath.Join(path, ".git"), 0700); err != nil {
		t.Fatal(err)
	}
	git := func(ctx context.Context, args ...string) ([]byte, error) {
		if args[3] == "worktree" {
			return []byte("worktree " + path + "\x00\x00"), nil
		}
		<-ctx.Done()
		return nil, ctx.Err()
	}
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	result, code := nodeWorktreeList(ctx, git, nodeWorktreeListArgs{Common: path})
	page, ok := result.(nodeWorktreeListResult)
	if code != "" || !ok || len(page.Worktrees) != 1 || page.Worktrees[0].Status.Error != "status unavailable" {
		t.Fatalf("code=%q result=%+v, want one row with a status error", code, result)
	}
}

func TestNodeWorktreeListLateEnumerationLeavesFullFirstProbe(t *testing.T) {
	path, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(filepath.Join(path, ".git"), 0700); err != nil {
		t.Fatal(err)
	}
	budget := 400*time.Millisecond + nodeCommandRunBudget(nodeCommandWorktreeList) - nodeCommandRunTimeout
	ctx, cancel := context.WithTimeout(t.Context(), budget)
	defer cancel()
	git := func(ctx context.Context, args ...string) ([]byte, error) {
		delay := 350 * time.Millisecond
		out := []byte("! ignored/\x00")
		if args[3] == "worktree" {
			deadline, _ := ctx.Deadline()
			delay = time.Until(deadline) - 50*time.Millisecond
			out = []byte("worktree " + path + "\x00\x00")
		}
		// Simulate enumeration finishing near its cutoff and a slow status.
		timer := time.NewTimer(delay)
		defer timer.Stop()
		select {
		case <-timer.C:
			return out, nil
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	result, code := nodeWorktreeList(ctx, git, nodeWorktreeListArgs{Common: path})
	page, ok := result.(nodeWorktreeListResult)
	if code != "" || !ok || len(page.Worktrees) != 1 || page.Worktrees[0].Status != (nodeWorktreeStatus{Ignored: 1}) {
		t.Fatalf("code=%q result=%+v, want one row with the ignored count", code, result)
	}
}

func TestNodeWorktreeListExpiredPreflightReportsRowError(t *testing.T) {
	ctx, cancel := context.WithDeadline(t.Context(), time.Now().Add(-time.Second))
	defer cancel()
	status := nodeListStatus(ctx, func(context.Context, ...string) ([]byte, error) {
		t.Fatal("Git started after the row budget expired")
		return nil, nil
	}, filepath.Join(t.TempDir(), "missing"))
	if status.Error != "status unavailable" {
		t.Fatalf("status=%+v, want an unavailable status after the probe deadline", status)
	}
}
