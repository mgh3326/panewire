package panewire

import (
	"context"
	"encoding/json"
	"fmt"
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

	"github.com/coder/websocket"
	"golang.org/x/sys/unix"
)

// budgetClock stands in for the wall clock of a node command's deadlines:
// spend moves it on and ends every context whose budget has run out.
type budgetClock struct {
	sync.Mutex
	now   time.Duration
	open  []budgetDeadline
	asked []time.Duration
}

type budgetDeadline struct {
	at     time.Duration
	cancel context.CancelFunc
}

func (c *budgetClock) withTimeout(parent context.Context, budget time.Duration) (context.Context, context.CancelFunc) {
	ctx, cancel := context.WithCancel(parent)
	c.Lock()
	defer c.Unlock()
	c.asked = append(c.asked, budget)
	c.open = append(c.open, budgetDeadline{c.now + budget, cancel})
	return ctx, cancel
}

func (c *budgetClock) spend(d time.Duration) {
	c.Lock()
	defer c.Unlock()
	c.now += d
	for _, deadline := range c.open {
		if deadline.at <= c.now {
			deadline.cancel()
		}
	}
}

// commandOverPeer runs one worktree.remove the way a hub's node.command reaches
// the node, and returns the result the hub reads off the socket.
func commandOverPeer(t *testing.T, client *HubClient, raw json.RawMessage) map[string]any {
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
	client.handleNodeCommand(t.Context(), &hubClientConnection{connection: conn},
		hubOutboundMessage{Type: "node.command", RequestID: "cmd-1", CommandOp: nodeCommandWorktreeRemove, CommandArgs: raw})
	var result map[string]any
	select {
	case payload := <-replies:
		var reply nodeCommandReply
		if err := json.Unmarshal(payload, &reply); err != nil || reply.Error != "" || json.Unmarshal(reply.Result, &result) != nil {
			t.Fatalf("reply=%s err=%v", payload, err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("node sent no node.command.result")
	}
	return result
}

func TestWorktreeRemoveSnapshotRunBudget(t *testing.T) {
	const checks, save = 10 * time.Second, 19 * time.Second
	f := newSnapshotRemoval(t)
	h := fakeSnapshotHK(t, f, "")
	writeWorktreeFile(t, f.dir, "note", "local")
	clock := &budgetClock{}
	f.client.nodeTimeout = clock.withTimeout
	run := f.client.nodeGit
	f.client.nodeGit = func(ctx context.Context, args ...string) ([]byte, error) {
		if slices.Contains(args, "ls-remote") {
			clock.spend(checks)
		}
		return run(ctx, args...)
	}
	var once sync.Once
	h.onRequest = func() { once.Do(func() { clock.spend(save) }) }

	args := f.removeArgs(f.dir, f.head, nil)
	args["snapshot"] = f.proof
	raw, err := json.Marshal(args)
	if err != nil {
		t.Fatal(err)
	}
	result := commandOverPeer(t, f.client, raw)
	if result["outcome"] != nodeRemoveRemoved || result["saved_total"] != float64(1) {
		t.Fatalf("result=%v", result)
	}
	// The held copy goes after the reply.
	holds := filepath.Join(f.workRoot, nodeWorktreeHoldDir)
	eventually(t, 10*time.Second, "held checkout swept", func() bool {
		return slices.Equal(nodeWorktreeHoldNames(t, holds), []string{nodeWorktreeHoldOwner})
	})

	budget := nodeCommandRunBudgetFor(nodeCommandWorktreeRemove, raw)
	if budget != 40*time.Second || !slices.Equal(clock.asked, []time.Duration{budget, 20 * time.Second}) {
		t.Fatalf("budget=%s asked=%v", budget, clock.asked)
	}
	decoded, ok := decodeNodeCommandArgs(nodeCommandWorktreeRemove, raw)
	if !ok {
		t.Fatal("args refused")
	}
	// The hub waits for the whole run budget, the completion budget and delivery.
	if wait := hubNodeCommandWaitForArgs(nodeCommandWorktreeRemove, decoded); wait != budget+nodeWorktreeRemoveBudget+10*time.Second || wait != 80*time.Second {
		t.Fatalf("hub wait=%s for node budget %s", wait, budget)
	}
	delete(args, "snapshot")
	plain, err := json.Marshal(args)
	if err != nil {
		t.Fatal(err)
	}
	if got := nodeCommandRunBudgetFor(nodeCommandWorktreeRemove, plain); got != nodeCommandRunTimeout {
		t.Fatalf("plain removal budget=%s", got)
	}
}

// inPlaceSnapshotRemoval is a snapshot removal, its tracked files at HEAD, of a
// checkout that can only be removed in place for the reason way names.
func inPlaceSnapshotRemoval(t *testing.T, way string) *snapshotRemovalFixture {
	t.Helper()
	f := newSnapshotRemoval(t)
	nodeGit(t, f.dir, "restore", "code.cs")
	switch way {
	case "populated submodule":
		f.addSubmodule(t)
	case "unpopulated submodule":
		f.addSubmodule(t)
		f.dir, f.head = f.addWorktree(t, "bare-sub")
	case "other device":
		f.client.nodeWorktreeSameDevice = func(*os.File, *os.File) (bool, error) { return false, nil }
		f.client.nodeWorktreeHoldRename = func(int, string, int, string) error { return unix.EXDEV }
	}
	saved, err := handoverSnapshotPush(t.Context(), f.dir, t.TempDir(), "sample", nil)
	if err != nil {
		t.Fatal(err)
	}
	f.proof.Commit, f.proof.Ref = saved.Commit, saved.Ref
	return f
}

func TestWorktreeRemoveSnapshotInPlaceLocalFiles(t *testing.T) {
	for _, way := range []string{"populated submodule", "unpopulated submodule", "other device"} {
		for _, kind := range []string{"untracked", "intent"} {
			t.Run(way+"/"+kind, func(t *testing.T) {
				f := inPlaceSnapshotRemoval(t, way)
				h := fakeSnapshotHK(t, f, "")
				writeWorktreeFile(t, f.dir, "note", "local")
				if kind == "intent" {
					nodeGit(t, f.dir, "add", "-N", "note")
				}
				before := f.snapshot(t)
				if got := f.check(t, nodeRemoveUntrackedUnsaved, "note"); got["reason"] != "in_place" {
					t.Fatal(got)
				}
				if after := f.snapshot(t); !reflect.DeepEqual(after, before) {
					t.Fatalf("refusal changed checkout: %v", after)
				}
				h.Lock()
				defer h.Unlock()
				if h.requests != 0 {
					t.Fatalf("hk requests=%d before an in-place refusal", h.requests)
				}
			})
		}
		t.Run(way+"/no local files", func(t *testing.T) {
			f := inPlaceSnapshotRemoval(t, way)
			if way == "other device" {
				f.check(t, nodeRemoveRemoved)
				return
			}
			// The in-place gate reads no submodule, so a gitlink has always
			// answered dirty with no path to name.
			if got := f.check(t, nodeOutcomeDirty); got["files_total"] != float64(0) {
				t.Fatal(got)
			}
		})
	}
}

// A rename can answer EXDEV although the devices compared equal, as across two
// mounts of one file system.
func TestWorktreeRemoveSnapshotInPlaceAfterSave(t *testing.T) {
	f := inPlaceSnapshotRemoval(t, "")
	h := fakeSnapshotHK(t, f, "")
	writeWorktreeFile(t, f.dir, "note", "local")
	nodeGit(t, f.dir, "add", "-N", "note")
	f.client.nodeWorktreeHoldRename = func(int, string, int, string) error { return unix.EXDEV }
	before := f.snapshot(t)
	if got := f.check(t, nodeRemoveUntrackedUnsaved, "note"); got["reason"] != "in_place" || got["saved_document"] != nil {
		t.Fatal(got)
	}
	if after := f.snapshot(t); !reflect.DeepEqual(after, before) {
		t.Fatalf("refusal changed checkout: %v", after)
	}
	h.Lock()
	defer h.Unlock()
	if len(h.documents) != 1 {
		t.Fatalf("documents=%d, want the save before the rename", len(h.documents))
	}
}

func TestWorktreeRemoveSnapshotEvidenceKey(t *testing.T) {
	f := newSnapshotRemoval(t)
	h := fakeSnapshotHK(t, f, "")
	writeWorktreeFile(t, f.dir, "note", "local")
	// No hand-over ref can carry two dots in a row; a pull head does.
	f.proof.Job, f.proof.Ref = "build..retry", "refs/pull/3/head"
	nodeGit(t, f.dir, "push", "-q", "origin", f.proof.Commit+":"+f.proof.Ref)
	if got := f.check(t, nodeRemoveUntrackedUnsaved, "note"); got["reason"] != "save_failed" {
		t.Fatal(got)
	}
	h.Lock()
	defer h.Unlock()
	if h.requests != 0 {
		t.Fatalf("hk requests=%d for a key hk refuses", h.requests)
	}
}

// mp3Frame is one silent MPEG 2 Layer III frame, 64 kbit/s at 22.05 kHz: 208
// bytes, without an ID3 tag.
var mp3Frame = "\xff\xf3\x80\xc4" + strings.Repeat("\x00", 204)

func TestWorktreeRemoveSnapshotMP3(t *testing.T) {
	t.Run("two frames", func(t *testing.T) {
		f := newSnapshotRemoval(t)
		h := fakeSnapshotHK(t, f, "")
		writeWorktreeFile(t, f.dir, "sound.mp3", mp3Frame+mp3Frame)
		f.check(t, nodeRemoveRemoved)
		h.Lock()
		defer h.Unlock()
		if h.types["sound.mp3"] != "audio/mpeg" {
			t.Fatalf("types=%v", h.types)
		}
	})
	t.Run("one frame sync", func(t *testing.T) {
		f := newSnapshotRemoval(t)
		h := fakeSnapshotHK(t, f, "")
		writeWorktreeFile(t, f.dir, "noise", "\xff\xf3\x80\xc4\x00\x9b\x17\x00\x42\xe1"+strings.Repeat("\x01\xfe\x7c", 100))
		if got := f.check(t, nodeRemoveUntrackedUnsaved, "noise"); got["reason"] != "type_not_accepted" {
			t.Fatal(got)
		}
		h.Lock()
		defer h.Unlock()
		if h.requests != 0 {
			t.Fatal("uploaded before preflight")
		}
	})
}

func TestNodeSnapshotMIMESound(t *testing.T) {
	for _, tc := range []struct{ name, body, want string }{
		{"wav", "RIFF\x24\x00\x00\x00WAVEfmt " + strings.Repeat("\x00", 64), "audio/wave"},
		{"tagged", "ID3\x04\x00\x00\x00\x00\x00\x00" + mp3Frame, "audio/mpeg"},
		{"two frames", mp3Frame + mp3Frame, "audio/mpeg"},
		{"one frame that ends the file", mp3Frame, ""},
		{"one frame then noise", mp3Frame + strings.Repeat("\x00", 300), ""},
		{"frames of two sample rates", mp3Frame + "\xff\xf3\x84\xc4\x00\x00", ""},
		{"Layer II", strings.Repeat("\xff\xfd\x90\x00"+strings.Repeat("\x00", 413), 2), ""},
		{"text that starts with ID3", "ID3,name,token\n1,a,b\n", ""},
		{"ID3 with a bad size", "ID3\x04\x00\x00\x00\x00\x80\x00", ""},
		{"ID3 cut short", "ID3\x04\x00\x00", ""},
		{"bare sync bits", "\xff\xfb\x00\x00", ""},
	} {
		if got := nodeSnapshotMIME("sound", []byte(tc.body)); got != tc.want {
			t.Errorf("%s: %q, want %q", tc.name, got, tc.want)
		}
	}
}

// A file named like the empty tree's id must not make git's arguments
// ambiguous.
func TestWorktreeRemoveSnapshotEmptyTreeName(t *testing.T) {
	t.Run("remove", func(t *testing.T) {
		f := newSnapshotRemoval(t)
		fakeSnapshotHK(t, f, "refused")
		name := nodeGit(t, f.dir, "hash-object", "-t", "tree", "--stdin")
		writeWorktreeFile(t, f.dir, name, "local")
		if got := f.check(t, nodeRemoveUntrackedUnsaved, name); got["reason"] != "save_failed" {
			t.Fatal(got)
		}
		if body, err := os.ReadFile(filepath.Join(f.dir, name)); err != nil || string(body) != "local" {
			t.Fatalf("local file lost: %q %v", body, err)
		}
	})
	t.Run("hand-over snapshot", func(t *testing.T) {
		work, _, _ := handoverRepo(t)
		name := handoverGit(t, work, "hash-object", "-t", "tree", "--stdin")
		writeSnapshotFile(t, work, name, "local")
		result, code := nodeRun(t, snapshotClient(t, work), nodeCommandHandoverSnapshot, snapshotArgs(t, work))
		if code != "" || result["outcome"] != handoverSnapshotOK || !reflect.DeepEqual(result["untracked"], []any{name}) {
			t.Fatalf("result=%v code=%q", result, code)
		}
	})
}

func TestNodeWorktreeRemoveExpendableShowStash(t *testing.T) {
	f := newExpendableFixture(t)
	writeWorktreeFile(t, f.clone, "code.cs", "stashed\n")
	nodeGit(t, f.clone, "stash", "push", "-q")
	nodeGit(t, f.clone, "config", "status.showStash", "true")
	if got := nodeGit(t, f.dir, "status", "--porcelain=v2"); !strings.Contains(got, "# stash 1") {
		t.Fatalf("fixture has no stash header: %q", got)
	}
	writeWorktreeFile(t, f.dir, "code.cs", "kept\n")
	f.requireDirty(t, expendableGlobs, "code.cs")
	nodeGit(t, f.dir, "checkout", "-q", "--", "code.cs")
	changed := f.engineChanges(t)
	result := f.remove(t, expendableGlobs)
	f.requireRemoved(t, result)
	if !reflect.DeepEqual(result["changed"], changed) || result["changed_total"] != float64(len(changed)) {
		t.Fatal(fmt.Sprint(result))
	}
}
