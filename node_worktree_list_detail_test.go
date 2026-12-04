package panewire

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/coder/websocket"
)

// worktreeListReplyOverPeer returns the node.command.result read by the hub.
func worktreeListReplyOverPeer(t *testing.T, ctx context.Context, client *HubClient, common string, advertise func(*hubClientConnection)) []byte {
	t.Helper()
	replies := make(chan []byte, 1)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := websocket.Accept(w, r, nil)
		if err != nil {
			return
		}
		defer conn.CloseNow()
		if _, payload, err := conn.Read(r.Context()); err == nil {
			replies <- payload
		}
	}))
	defer server.Close()
	conn, _, err := websocket.Dial(t.Context(), r6WSURL(server.URL, ""), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.CloseNow()
	peer := &hubClientConnection{connection: conn}
	advertise(peer)
	args, _ := json.Marshal(map[string]any{"common": common})
	client.handleNodeCommand(ctx, peer, hubOutboundMessage{Type: "node.command", RequestID: "cmd-1", CommandOp: nodeCommandWorktreeList, CommandArgs: args})
	select {
	case payload := <-replies:
		return payload
	case <-time.After(10 * time.Second):
		t.Fatal("node sent no node.command.result")
	}
	return nil
}

// hk 6061: a hub before #812 refuses a worktree.list invalid_args reply that
// carries detail, so the node sends common_dir_missing only to a hub that
// advertised worktree_list_detail in hub.features. Any other hub gets the
// four-field invalid_args reply it already accepts.
func TestNodeWorktreeListDetailOnlyForAHubThatAdvertisedIt(t *testing.T) {
	for name, test := range map[string]struct {
		advertise func(*hubClientConnection)
		detail    bool
	}{
		"hub did not advertise": {advertise: func(*hubClientConnection) {}},
		"hub advertised":        {advertise: func(peer *hubClientConnection) { peer.acceptsWorktreeListDetail.Store(true) }, detail: true},
	} {
		t.Run(name, func(t *testing.T) {
			payload := worktreeListReplyOverPeer(t, t.Context(), &HubClient{}, filepath.Join(t.TempDir(), "missing"), test.advertise)
			var fields map[string]json.RawMessage
			if err := json.Unmarshal(payload, &fields); err != nil {
				t.Fatalf("reply=%s err=%v", payload, err)
			}
			if _, carried := fields["detail"]; carried != test.detail {
				t.Fatalf("reply=%s, want detail present=%v", payload, test.detail)
			}
			want := 4 // type, request_id, op, error: the frame an older hub accepts
			if test.detail {
				want = 5
			}
			if len(fields) != want {
				t.Fatalf("reply has %d fields, want %d: %s", len(fields), want, payload)
			}
			result, ok := parseHubNodeCommandResult(payload)
			if !ok || result.Error != "invalid_args" || result.Op != nodeCommandWorktreeList {
				t.Fatalf("hub refuses reply %s (ok=%v)", payload, ok)
			}
			if test.detail && result.Detail != nodeWorktreeListCommonDirMissing {
				t.Fatalf("detail=%q, want %s", result.Detail, nodeWorktreeListCommonDirMissing)
			}
		})
	}
}

func TestHubFeaturesAdvertiseWorktreeListDetail(t *testing.T) {
	features := hubFeaturesFrame().Features
	for _, feature := range []string{hubFeatureWorktreeListDetail, hubFeatureWorktreeListFailureDetail} {
		if !slices.Contains(features, feature) {
			t.Fatalf("hub.features=%v, missing %s", features, feature)
		}
	}
}

func TestNodeWorktreeListGitFailureDetail(t *testing.T) {
	common := t.TempDir()
	if err := os.Mkdir(filepath.Join(common, ".git"), 0700); err != nil {
		t.Fatal(err)
	}
	client := &HubClient{nodeGit: func(ctx context.Context, args ...string) ([]byte, error) {
		return exec.CommandContext(ctx, "/bin/sh", "-c", "printf 'earlier line\\nfatal: bad boolean config value SECRET_FIXTURE for core.bare\\n' >&2; exit 128").Output()
	}}
	for _, enabled := range []bool{false, true} {
		payload := worktreeListReplyOverPeer(t, t.Context(), client, common, func(peer *hubClientConnection) {
			peer.acceptsWorktreeListDetail.Store(true)
			peer.acceptsWorktreeListFailureDetail.Store(enabled)
		})
		result, ok := parseHubNodeCommandResult(payload)
		want := ""
		if enabled {
			want = "git worktree list rc=128: invalid Git configuration"
		}
		if !ok || result.Error != "herdr_failed" || result.Detail != want {
			t.Fatalf("reply=%s want detail=%q", payload, want)
		}
	}
}

func TestNodeWorktreeListDeadlineDetail(t *testing.T) {
	common := t.TempDir()
	if err := os.Mkdir(filepath.Join(common, ".git"), 0700); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 150*time.Millisecond)
	defer cancel()
	client := &HubClient{nodeGit: func(context.Context, ...string) ([]byte, error) {
		return []byte("worktree " + common + "\x00\x00"), nil
	}}
	result, code := nodeWorktreeList(ctx, client.nodeGit, nodeWorktreeListArgs{Common: common})
	if code != "herdr_failed" || result != "deadline before first row" {
		t.Fatalf("result=%v code=%q", result, code)
	}
}

func TestNodeWorktreeListCLIGitFailureDetail(t *testing.T) {
	fixture := nodeReapSetup(t, nil)
	dir := t.TempDir()
	// The preflight sees a .git entry, but Git itself refuses the directory.
	if err := os.Mkdir(filepath.Join(dir, ".git"), 0700); err != nil {
		t.Fatal(err)
	}
	operator := filepath.Join(t.TempDir(), "operator.env")
	if err := os.WriteFile(operator, []byte("HUB_MACHINE_ID=operator\nHUB_TOKEN="+pw2OperatorToken+"\n"), 0600); err != nil {
		t.Fatal(err)
	}
	var stdout, stderr bytes.Buffer
	args := []string{"worktree-list", "--hub-url", fixture.server.URL, "--hub-token-env", operator, "--host", "node-a", "--common", dir, "--all"}
	deps := hubCLIDeps{AllowInsecureForTests: true}
	probe := slices.Clone(args)
	probe[len(probe)-2] = filepath.Join(dir, "missing")
	eventually(t, 5*time.Second, "node received hub features", func() bool {
		var probeStderr bytes.Buffer
		runNodeCLI(probe, &bytes.Buffer{}, &probeStderr, deps)
		return strings.Contains(probeStderr.String(), nodeWorktreeListCommonDirMissing)
	})
	code := runNodeCLI(args, &stdout, &stderr, deps)
	if code != ExitDaemonUnavailable || stdout.Len() != 0 || !strings.Contains(stderr.String(), `herdr_failed "git worktree list rc=128: not a Git repository"`) {
		t.Fatalf("code=%d stdout=%q stderr=%q", code, stdout.String(), stderr.String())
	}
}

func TestWorktreeListHubRejectsTerminalControlDetail(t *testing.T) {
	payload := []byte(`{"type":"node.command.result","request_id":"cmd-1","op":"worktree.list","error":"herdr_failed","detail":"git error\u001b[2J"}`)
	if _, ok := parseHubNodeCommandResult(payload); ok {
		t.Fatal("hub accepted terminal escape in worktree.list detail")
	}
}

func TestNodeWorktreeListEnumerationDeadline(t *testing.T) {
	common := t.TempDir()
	if err := os.Mkdir(filepath.Join(common, ".git"), 0700); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), nodeWorktreePageReplyBudget+nodeWorktreeStatusBudget+50*time.Millisecond)
	defer cancel()
	git := func(ctx context.Context, _ ...string) ([]byte, error) {
		<-ctx.Done()
		return nil, ctx.Err()
	}
	result, code := nodeWorktreeList(ctx, git, nodeWorktreeListArgs{Common: common})
	if code != "herdr_failed" || result != "deadline before first row" || ctx.Err() != nil {
		t.Fatalf("result=%v code=%q command context=%v", result, code, ctx.Err())
	}
}
