package panewire

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/mgh3326/panewire/internal/fleet"
)

func TestBrowserVerdict(t *testing.T) {
	now := time.Date(2027, 1, 2, 0, 0, 0, 0, time.UTC)
	home := t.TempDir()
	work := filepath.Join(home, "tree")
	if err := os.MkdirAll(filepath.Join(work, "safe", "data"), 0700); err != nil {
		t.Fatal(err)
	}
	alias := filepath.Join(home, "alias")
	if err := os.Symlink(work, alias); err != nil {
		t.Fatal(err)
	}
	born := now.Add(-12 * time.Hour)
	shell := browserID{PID: 1, Started: born.Add(-time.Second)}
	open := browserOwner{Pane: "p", Shell: shell}
	gone := open
	gone.Gone = now.Add(-10 * time.Minute)
	recent := gone
	recent.Gone = recent.Gone.Add(time.Second)
	ended := fleet.BrowserJob{ID: "old", Dir: alias, Ended: gone.Gone}
	live := fleet.BrowserJob{ID: "new", Worktree: alias}
	for _, tc := range []struct {
		want, scope, profile string
		owner                browserOwner
		chain, listed, young bool
		jobs                 []fleet.BrowserJob
	}{
		{"unreadable", "jobs", alias + "/safe/data", open, true, true, false, nil},
		{"named_by_lane", "jobs", alias + "/safe/data", open, true, true, false, nil},
		{"live_pane", "jobs", "", open, true, true, false, nil},
		{"owner_pane_open", "jobs", "", recent, false, true, false, nil},
		{"grace", "jobs", work + "/data", recent, false, false, false, []fleet.BrowserJob{live}},
		{"owner_gone", "jobs", work + "/data", gone, false, false, false, []fleet.BrowserJob{live}},
		{"live_job_folder", "jobs", work + "/data", browserOwner{}, false, false, false, []fleet.BrowserJob{ended, live}},
		{"job_ended", "jobs", work + "/data", browserOwner{}, false, false, false, []fleet.BrowserJob{ended}},
		{"not_from_a_job", "jobs", work + "shop", browserOwner{}, false, true, true, []fleet.BrowserJob{ended}},
		{"young", "headless", "", browserOwner{}, false, true, true, nil},
		{"may_be_live", "headless", "", browserOwner{}, false, true, false, nil},
		{"no_owner", "headless", "", browserOwner{}, false, false, false, nil},
		{"default_profile", "jobs", "", gone, false, false, false, nil},
		{"default_profile", "jobs", home + "/.config/google-chrome", browserOwner{}, false, false, false, []fleet.BrowserJob{ended}},
	} {
		t.Run(tc.want, func(t *testing.T) {
			pass := browserPass{now: now, home: home, config: browserConfig{Scope: tc.scope, Keep: []browserKeep{{Profile: work + "/safe", Lane: "sample"}}}, jobs: tc.jobs, shells: map[browserID]string{}}
			if tc.listed {
				pass.shells[shell] = "p"
			}
			p := browserProc{browserID: browserID{PID: 3, Started: born}, name: "chrome", profile: tc.profile, cwd: work + "shop"}
			if tc.young {
				p.Started = born.Add(time.Second)
			}
			if tc.want == "default_profile" {
				p.cwd = work + "/test"
			}
			ancestor := ""
			if tc.chain {
				ancestor = "p"
			}
			if tc.want == "unreadable" {
				dir := filepath.Join(home, ".config", "panewire")
				if err := os.MkdirAll(dir, 0700); err != nil {
					t.Fatal(err)
				}
				raw, err := json.Marshal(pass.config)
				if err != nil {
					t.Fatal(err)
				}
				writeMode0600(t, dir, "browsers.json", string(raw))
				observer := browserObserver{home: home, sameShell: func(browserProc) bool { return true },
					processes: func(context.Context) (map[int]browserProc, error) { return map[int]browserProc{p.PID: p}, nil },
					shells:    func(context.Context) (map[string]int, error) { return map[string]int{}, nil },
					ledger:    func() ([]fleet.BrowserJob, error) { return nil, nil },
					put: func(context.Context, string, string, string, string) error {
						t.Fatal("published named profile without store")
						return nil
					},
				}
				if pass.judge(p, tc.owner, ancestor).Reason != "named_by_lane" {
					t.Fatal("missing competing keep rule")
				}
				observer.pass(t.Context(), &HubClient{machineID: "test", now: func() time.Time { return now }})
				return
			}
			if tc.want == "grace" {
				if reason := pass.judge(p, browserOwner{}, "").Reason; reason != "live_job_folder" {
					t.Fatal("missing competing live job")
				}
			}
			row := pass.judge(p, tc.owner, ancestor)
			want := "keep"
			if tc.want == "owner_gone" || tc.want == "job_ended" || tc.want == "no_owner" {
				want = "would_quit"
			}
			if row.Reason != tc.want || row.Verdict != want {
				t.Fatalf("got %+v", row)
			}
		})
	}
}

func browserFixture(t *testing.T, platform string) map[int]browserProc {
	t.Helper()
	return browserSnapshot(t, platform, 0)
}

func browserSnapshot(t *testing.T, platform string, offset int) map[int]browserProc {
	t.Helper()
	procs, _ := browserSample(t, platform, offset)
	return procs
}

func browserSample(t *testing.T, platform string, offset int) (map[int]browserProc, browserSource) {
	t.Helper()
	data, err := os.ReadFile("testdata/browser_" + platform + ".txt")
	if err != nil {
		t.Fatal(err)
	}
	if offset == 4 {
		data = []byte(strings.NewReplacer("00:00:00", "00:00:05", "00:01:00", "00:01:05", "00:02:00", "00:02:05", "00:02:01", "00:02:06").Replace(string(data)))
	}
	source := browserFixtureSource(t, platform, offset)
	procs, err := parseBrowserPS(t.Context(), string(data), 501, platform, 0, source)
	if err != nil {
		t.Fatal(err)
	}
	return procs, source
}

func browserFixtureSource(t *testing.T, platform string, offset int) browserSource {
	t.Helper()
	link := func(path string) (string, error) {
		if strings.HasSuffix(path, "/cwd") {
			return "/work/sample", nil
		}
		if path == "/proc/12/exe" && (offset == 6 || offset == 7) {
			if offset == 6 {
				return "/opt/google/chrome-beta/chrome", nil
			}
			return "/opt/google/chrome-unstable/chrome", nil
		}
		return map[string]string{"/proc/10/exe": "/bin/bash", "/proc/11/exe": "/bin/node", "/proc/12/exe": "/bin/chrome-headless-shell", "/proc/13/exe": "/bin/helper", "/proc/14/exe": "/bin/firefox"}[path], nil
	}
	read := func(path string) ([]byte, error) {
		if path == "/proc/sys/kernel/random/boot_id" {
			if offset == 5 {
				return []byte("second-boot"), nil
			}
			return []byte("first-boot"), nil
		}
		if path == "/proc/stat" {
			if offset == 4 {
				return []byte("btime 1798761605\n"), nil
			}
			return []byte("btime 1798761600\n"), nil
		}
		if strings.HasSuffix(path, "/status") {
			return []byte("Uid:\t501\t501\t501\t501\n"), nil
		}
		if strings.HasSuffix(path, "/stat") {
			var pid int
			fmt.Sscanf(path, "/proc/%d/stat", &pid)
			ticks := map[int]int{10: 0, 11: 6000, 12: 12000, 13: 12100}[pid]
			if offset < 4 {
				ticks += offset
			}
			return []byte(fmt.Sprintf("%d (a ) b) S %d %s%d", pid, map[int]int{10: 1, 11: 10, 12: 11, 13: 12}[pid], strings.Repeat("0 ", 17), ticks)), nil
		}
		if path == "/proc/12/cmdline" && (offset == 6 || offset == 7) {
			channel := map[int]string{6: "beta", 7: "unstable"}[offset]
			return []byte("google-chrome-" + channel + "\x00--user-data-dir=/home/sample/.config/google-chrome-" + channel + "\x00"), nil
		}
		if offset == 3 && path == "/proc/12/cmdline" {
			return []byte("chrome\x00--user-data-dir=alias/../data\x00"), nil
		}
		if path != "/proc/12/cmdline" {
			t.Fatal("unexpected process read", path)
		}
		return []byte("chrome-headless-shell\x00--user-data-dir=/tmp/a folder\x00--other=MARKED_PRIVATE_VALUE\x00"), nil
	}
	cwd := func(context.Context, int64) (string, error) { return "/work/sample", nil }
	source := browserSource{link: link, read: read, cwd: cwd}
	if platform != "linux" {
		source.darwinInfo = func(pid int) (browserIdentity, error) {
			epoch := time.Date(2027, 1, 1, 0, 0, 0, offset*1000, time.UTC)
			return browserIdentity{uid: 501, parent: map[int]int{10: 1, 11: 10, 12: 11, 13: 12}[pid], started: epoch.Add(map[int]time.Duration{10: 0, 11: time.Minute, 12: 2 * time.Minute, 13: 2*time.Minute + time.Second}[pid])}, nil
		}
		source.darwinArgs = func(pid int) ([]byte, error) {
			if pid == 13 {
				return browserArgv("firefox", "-profile", "/tmp/example"), nil
			}
			if pid != 11 {
				t.Fatal("unexpected argument read", pid)
			}
			switch offset {
			case 1:
				return browserArgv("chrome", "--other=prefix --user-data-dir=/tmp/MARKED_PRIVATE_VALUE"), nil
			case 2:
				return browserArgv("chrome", "--user-data-dir=/Users/sample/Library/Application Support/Google/Chrome"), nil
			}
			return browserArgv("chrome", "--user-data-dir=/tmp/sample", "--other=MARKED_PRIVATE_VALUE"), nil
		}
	}
	return source
}

func TestBrowserPS(t *testing.T) {
	for _, platform := range []string{"linux", "macos"} {
		procs := browserFixture(t, platform)
		rows, live := browserTrees(procs, map[browserID]string{procs[10].browserID: "p"})
		root, count, memory := 11, 3, int64(90*1024)
		if platform == "linux" {
			root, count, memory = 12, 2, 70*1024
		}
		if len(procs) != 4 || len(rows) != 1 || rows[0].PID != root || rows[0].rss != memory || rows[0].count != count || live[rows[0].browserID] != "p" {
			t.Fatalf("%s tree %+v", platform, rows)
		}
		if platform == "macos" && (rows[0].name != "Google Chrome" || rows[0].profile != "/tmp/sample" || procs[13].profile != "/tmp/example") {
			t.Fatal("bundle or profile")
		}
		if platform == "linux" && (procs[11].name != "" || procs[12].name != "chrome-headless-shell" || procs[12].profile != "/tmp/a folder") {
			t.Fatal("proc executable or arguments")
		}
	}
}

func TestBrowserOrdinaryParent(t *testing.T) {
	data, err := os.ReadFile("testdata/browser_linux.txt")
	if err != nil {
		t.Fatal(err)
	}
	fixture := browserFixtureSource(t, "linux", 0)
	for _, exe := range []string{"node", "npm"} {
		source := fixture
		source.link = func(path string) (string, error) {
			if path == "/proc/11/exe" {
				return "/bin/" + exe, nil
			}
			return fixture.link(path)
		}
		procs, err := parseBrowserPS(t.Context(), string(data), 501, "linux", 0, source)
		if err != nil {
			t.Fatal(err)
		}
		rows, live := browserTrees(procs, map[browserID]string{procs[10].browserID: "pane"})
		if len(rows) != 1 || rows[0].PID != 12 || live[rows[0].browserID] != "pane" || len(live) != 1 {
			t.Fatalf("%s parent changed the roots or ownership: %+v", exe, rows)
		}
		delete(procs, 12)
		if rows, _ := browserTrees(procs, nil); len(rows) != 0 {
			t.Fatalf("%s without browser produced a row", exe)
		}
	}
}

func browserArgv(args ...string) []byte {
	raw := binary.NativeEndian.AppendUint32(nil, uint32(len(args)))
	path := "/Applications/Example"
	raw = append(raw, path...)
	raw = append(raw, make([]byte, 8-len(path)%8)...)
	return append(raw, []byte(strings.Join(args, "\x00")+"\x00--user-data-dir=/tmp/MARKED_PRIVATE_VALUE\x00")...)
}

func TestBrowserDarwinArguments(t *testing.T) {
	if _, err := browserDarwinArgv(browserArgv("chrome")[:5]); err == nil {
		t.Fatal("accepted truncated argv")
	}
	for _, mode := range []int{1, 2} {
		p := browserSnapshot(t, "macos", mode)[11]
		if mode == 2 && p.profile != "/Users/sample/Library/Application Support/Google/Chrome" {
			t.Error("spaced profile truncated")
		}
		if mode == 1 && p.profile != "" {
			t.Error("unrelated argument became a profile")
		}
		pass := browserPass{home: "/Users/sample", config: browserConfig{Scope: "jobs"}, now: p.Started.Add(24 * time.Hour)}
		row := pass.judge(p, browserOwner{Pane: "p", Gone: p.Started}, "")
		listing, err := json.Marshal(browserListing{Rows: []browserRow{row}})
		if err != nil || strings.Contains(string(listing), "MARKED_PRIVATE_VALUE") || row.Reason != "default_profile" {
			t.Errorf("mode %d profile failed protection or privacy", mode)
		}
	}
}

func TestBrowserWrapperExit(t *testing.T) {
	procs := browserFixture(t, "linux")
	shell := procs[10].browserID
	id := procs[12].browserID
	pass := browserPass{now: id.Started.Add(time.Hour), config: browserConfig{Scope: "jobs"}, shells: map[browserID]string{shell: "p"}}
	path := filepath.Join(t.TempDir(), "store.db")
	db, err := OpenStore(path)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { db.Close() }()
	observe := func(want string) {
		t.Helper()
		roots, live := browserTrees(procs, pass.shells)
		owners, err := db.browserOwners(t.Context(), pass, procs, live)
		if err != nil || len(roots) != 1 {
			t.Fatalf("roots %+v error %v", roots, err)
		}
		p := roots[0]
		if row := pass.judge(p, owners[p.browserID], live[p.browserID]); row.Reason != want {
			t.Fatalf("want %s got %+v", want, row)
		}
	}
	observe("live_pane")
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	db, err = OpenStore(path)
	if err != nil {
		t.Fatal(err)
	}
	delete(procs, 11)
	p := procs[12]
	p.parent = 1
	procs[12] = p
	pass.now = pass.now.Add(time.Minute)
	observe("owner_pane_open")
	delete(pass.shells, shell)
	observe("grace")
	pass.now = pass.now.Add(browserGrace)
	observe("owner_gone")
}

func TestBrowserProcessBirth(t *testing.T) {
	for _, platform := range []string{"linux", "macos"} {
		a, b := browserSnapshot(t, platform, 1), browserSnapshot(t, platform, 2)
		for _, pid := range []int{10, 11, 12} {
			if (platform == "linux") != (a[pid].LinuxStart != "") {
				t.Fatal("wrong platform identity")
			}
			if a[pid].browserID == b[pid].browserID || a[pid].Started.Unix() != b[pid].Started.Unix() {
				t.Fatalf("%s pid %d: %v %v", platform, pid, a[pid].Started, b[pid].Started)
			}
		}
	}
}

func TestBrowserBusyHost(t *testing.T) {
	data, err := os.ReadFile("testdata/browser_linux.txt")
	if err != nil {
		t.Fatal(err)
	}
	var list strings.Builder
	for pid := 100; pid < 150; pid++ {
		fmt.Fprintf(&list, "501 %d 1 Fri Jan  1 00:00:00 2027 5 compiler\n", pid)
	}
	list.Write(data)
	fixture := browserFixtureSource(t, "linux", 0)
	for _, tc := range []struct {
		label             string
		changes, attempts int
		writes            int
	}{
		{"vanished", 0, 1, 1},
		{"recovers", 2, 3, 1},
		{"unstable", 3, 3, 0},
		{"ancestor", 3, 3, 0},
		{"denied", 0, 1, 0},
	} {
		t.Run(tc.label, func(t *testing.T) {
			home := t.TempDir()
			dir := filepath.Join(home, ".config", "panewire")
			if err := os.MkdirAll(dir, 0700); err != nil {
				t.Fatal(err)
			}
			writeMode0600(t, dir, "browsers.json", `{"scope":"jobs"}`)
			db := NewMemoryStore(t)
			defer db.Close()
			client := &HubClient{machineID: "sample", outbox: db, now: func() time.Time { return time.Unix(1800000000, 0) }}
			var reads, exits, writes int
			observer := browserObserver{home: home, sameShell: fixture.sameShell,
				processes: func(ctx context.Context) (map[int]browserProc, error) {
					reads++
					src := fixture
					src.read = func(path string) ([]byte, error) {
						if strings.HasSuffix(path, "/stat") && path != "/proc/stat" {
							var pid int
							fmt.Sscanf(path, "/proc/%d/stat", &pid)
							if pid >= 100 {
								exits++
								return nil, os.ErrNotExist
							}
						}
						if path == "/proc/13/status" || tc.label == "denied" && path == "/proc/11/status" {
							return nil, os.ErrPermission
						}
						raw, err := fixture.read(path)
						if tc.label == "ancestor" && path == "/proc/11/stat" {
							raw = bytes.Replace(raw, []byte(" S 10 "), []byte(" S 1 "), 1)
						} else if tc.label != "ancestor" && path == "/proc/12/stat" && reads <= tc.changes {
							raw = bytes.Replace(raw, []byte(" S 11 "), []byte(" S 1 "), 1)
						}
						return raw, err
					}
					return parseBrowserPS(ctx, list.String(), 501, "linux", 0, src)
				},
				shells: func(context.Context) (map[string]int, error) { return map[string]int{"p": 10}, nil },
				ledger: func() ([]fleet.BrowserJob, error) { return nil, nil },
				put: func(_ context.Context, _, _, _, body string) error {
					writes++
					var doc browserListing
					if err := json.Unmarshal([]byte(body), &doc); err != nil || len(doc.Rows) != 1 || doc.Rows[0].PID != 12 || doc.Rows[0].Reason != "live_pane" || doc.Rows[0].Count != 1 {
						t.Fatalf("wrong browser listing %+v %v", doc, err)
					}
					return nil
				},
			}
			observer.pass(t.Context(), client)
			if reads != tc.attempts || writes != tc.writes || exits < 50 {
				t.Fatalf("snapshots %d, writes %d, exits %d", reads, writes, exits)
			}
		})
	}
}

// Fail one lookup. An exiting process also disappears from the next
// identity lookup, while an unreadable live process still has its stat.
func browserReadFailure(t *testing.T, path string, failure error, exits bool) browserSource {
	t.Helper()
	fixture := browserFixtureSource(t, "linux", 0)
	src := fixture
	failed := false
	src.link = func(file string) (string, error) {
		if file == path {
			failed = true
			return "", failure
		}
		return fixture.link(file)
	}
	src.read = func(file string) ([]byte, error) {
		if failed && exits && file == filepath.Join(filepath.Dir(path), "stat") {
			return nil, os.ErrNotExist
		}
		if file == path {
			failed = true
			return nil, failure
		}
		return fixture.read(file)
	}
	return src
}

func TestBrowserReadFailures(t *testing.T) {
	data, err := os.ReadFile("testdata/browser_linux.txt")
	if err != nil {
		t.Fatal(err)
	}
	for _, path := range []string{"/proc/10/exe", "/proc/11/status", "/proc/12/stat", "/proc/12/exe", "/proc/12/cmdline", "/proc/12/cwd"} {
		for _, failure := range []error{os.ErrNotExist, syscall.ESRCH, os.ErrPermission} {
			exits := failure != os.ErrPermission
			src := browserReadFailure(t, path, failure, exits)
			procs, err := parseBrowserPS(t.Context(), string(data), 501, "linux", 0, src)
			if !exits {
				if !errors.Is(err, failure) {
					t.Errorf("%s: expected permission failure, got %v", path, err)
				}
			} else if err != nil || len(procs) != 3 {
				t.Errorf("%s: wanted three survivors, got %d %v", path, len(procs), err)
			}
		}
	}
}

func TestBrowserInconsistentRow(t *testing.T) {
	for _, change := range []string{"parent", "effective uid", "after cwd"} {
		t.Run(change, func(t *testing.T) {
			changed := false
			src := browserSource{
				read: func(path string) ([]byte, error) {
					switch path {
					case "/proc/stat":
						return []byte("btime 1798761600\n"), nil
					case "/proc/sys/kernel/random/boot_id":
						return []byte("first-boot"), nil
					case "/proc/11/status":
						uid := 501
						if change == "effective uid" {
							uid = 502
						}
						return []byte(fmt.Sprintf("Uid:\t501\t%d\t501\t501\n", uid)), nil
					case "/proc/11/stat":
						parent, ticks := 10, 6001
						if change == "parent" {
							parent = 1
						}
						if changed {
							ticks++
						}
						return []byte(fmt.Sprintf("11 (chrome) S %d %s%d", parent, strings.Repeat("0 ", 17), ticks)), nil
					case "/proc/11/cmdline":
						return []byte("chrome\x00"), nil
					}
					t.Fatal("unexpected read", path)
					return nil, os.ErrNotExist
				},
				link: func(path string) (string, error) {
					if strings.HasSuffix(path, "/cwd") {
						changed = change == "after cwd"
						return "/work/sample", nil
					}
					return "/bin/chrome", nil
				},
			}
			if _, err := parseBrowserPS(t.Context(), "501 11 10 Fri Jan  1 00:01:00 2027 20 chrome", 501, "linux", 0, src); err == nil {
				t.Fatal("accepted mixed process row")
			}
		})
	}
}

func TestBrowserBootShift(t *testing.T) {
	db := NewMemoryStore(t)
	defer db.Close()
	first := browserFixture(t, "linux")
	pass := browserPass{now: first[12].Started.Add(time.Hour), shells: map[browserID]string{first[10].browserID: "p"}}
	_, live := browserTrees(first, pass.shells)
	if _, err := db.browserOwners(t.Context(), pass, first, live); err != nil {
		t.Fatal(err)
	}
	for _, mode := range []int{4, 5} {
		procs := browserSnapshot(t, "linux", mode)
		child := procs[12]
		child.parent = 1
		procs[12] = child
		pass.shells = map[browserID]string{procs[10].browserID: "p"}
		_, live := browserTrees(procs, pass.shells)
		owners, err := db.browserOwners(t.Context(), pass, procs, live)
		if err != nil {
			t.Fatal(err)
		}
		o := owners[child.browserID]
		if mode == 4 && (o.Pane != "p" || !o.Gone.IsZero() || pass.shells[o.Shell] != "p") {
			t.Errorf("clock step lost browser or shell %+v, %+v, %+v", child.browserID, o, pass.shells)
		}
		if mode == 5 && o.Pane != "" {
			t.Error("new boot inherited owner")
		}
	}
}

func TestBrowserArgvPrivacy(t *testing.T) {
	var logs bytes.Buffer
	old := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&logs, nil)))
	defer slog.SetDefault(old)
	db := NewMemoryStore(t)
	defer db.Close()
	for _, args := range [][]string{
		{"chrome", "--user-data-dir", "https://example.org/?token=MARKED_PRIVATE_VALUE"}, {"chrome", "--", "--user-data-dir=/tmp/MARKED_PRIVATE_VALUE"}, {"--user-data-dir=/tmp/MARKED_PRIVATE_VALUE"}, {"", "about:blank"},
	} {
		decoded, err := browserDarwinArgv(browserArgv(args...))
		if err != nil {
			if args[0] == "" {
				continue
			}
			t.Fatal(err)
		}
		p := browserProc{name: "chrome", profile: browserProfile("chrome", decoded)}
		pass := browserPass{home: t.TempDir(), config: browserConfig{Scope: "jobs"}, now: time.Unix(7200, 0)}
		p.browserID = browserID{PID: 21, Started: time.Unix(2, 0).UTC()}
		shell := browserID{PID: 20, Started: time.Unix(1, 0).UTC()}
		pass.shells = map[browserID]string{shell: "p"}
		procs := map[int]browserProc{20: {browserID: shell}, 21: p}
		if _, err := db.browserOwners(t.Context(), pass, procs, map[browserID]string{p.browserID: "p"}); err != nil {
			t.Fatal(err)
		}
		var saved string
		if err := db.db.QueryRow("SELECT owner FROM browser_owners WHERE pid=21").Scan(&saved); err != nil {
			t.Fatal(err)
		}
		row := pass.judge(p, browserOwner{Pane: "p", Gone: time.Unix(1, 0)}, "")
		data, err := json.Marshal(browserListing{Rows: []browserRow{row}})
		if err != nil || strings.Contains(string(data)+saved+logs.String(), "MARKED_PRIVATE_VALUE") || row.Reason != "default_profile" {
			t.Errorf("argc=%d private value entered document or defeated protection", len(args))
		}
	}
}

func TestBrowserLinkBeforeParent(t *testing.T) {
	root := t.TempDir()
	tree := filepath.Join(root, "live")
	if err := os.MkdirAll(filepath.Join(tree, "sub"), 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(filepath.Join(tree, "sub"), filepath.Join(root, "alias")); err != nil {
		t.Fatal(err)
	}
	pass := browserPass{now: time.Date(2027, 1, 2, 0, 0, 0, 0, time.UTC), config: browserConfig{Scope: "jobs"}, jobs: []fleet.BrowserJob{{ID: "old", Dir: root, Ended: time.Unix(1, 0)}, {ID: "new", Worktree: tree}}}
	p := browserSnapshot(t, "linux", 3)[12]
	if p.profile != p.cwd+"/alias/../data" {
		t.Fatal("relative profile lost the link before resolution")
	}
	p.profile = root + strings.TrimPrefix(p.profile, p.cwd)

	if row := pass.judge(p, browserOwner{}, ""); row.Reason != "live_job_folder" {
		t.Fatalf("wrong target %+v", row)
	}
	pass.home = root
	if row := pass.judge(p, browserOwner{}, ""); row.Profile != "~/live/data" {
		t.Fatalf("wrong displayed folder %q", row.Profile)
	}
	pass.config.Keep = []browserKeep{{Profile: tree, Lane: "example"}}
	if row := pass.judge(p, browserOwner{}, ""); row.Reason != "named_by_lane" {
		t.Fatalf("missed protected folder %+v", row)
	}
}

func TestBrowserSession(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "spawn.json")
	client := &HubClient{spawnConfigPath: path}
	if _, err := client.browserSession(); err == nil {
		t.Fatal("explicit missing session silently defaulted")
	}
	client.spawnConfigDefault = true
	if session, err := client.browserSession(); err != nil || session != hubSpawnDefaultSession {
		t.Fatalf("implicit default %q %v", session, err)
	}
	writeMode0600(t, dir, "spawn.json", "{")
	if _, err := client.browserSession(); err == nil {
		t.Fatal("malformed session silently defaulted")
	}
	client.spawnConfigPath = t14SpawnConfig(t, t.TempDir())
	if session, err := client.browserSession(); err != nil || session != "worker" {
		t.Fatalf("configured session %q %v", session, err)
	}
}

func TestBrowserPass(t *testing.T) {
	for _, reopen := range []bool{false, true} {
		t.Run(fmt.Sprint("reopen=", reopen), func(t *testing.T) {
			var logs bytes.Buffer
			old := slog.Default()
			slog.SetDefault(slog.New(slog.NewTextHandler(&logs, nil)))
			defer slog.SetDefault(old)
			home := t.TempDir()
			dir := filepath.Join(home, ".config", "panewire")
			if err := os.MkdirAll(dir, 0700); err != nil {
				t.Fatal(err)
			}
			path := filepath.Join(home, "node.sqlite")
			now := time.Date(2027, 1, 2, 0, 0, 0, 0, time.UTC)
			client := &HubClient{machineID: "sample", now: func() time.Time { return now }}
			db, err := OpenStore(path)
			if err != nil {
				t.Fatal(err)
			}
			defer func() { db.Close() }()
			client.outbox = db
			procs := browserFixture(t, "linux")
			panes := map[string]int{"p": 10}
			var source string
			var calls, writes int
			var last string
			var listing browserListing
			bad := errors.New("unavailable")
			data, err := os.ReadFile("testdata/browser_linux.txt")
			if err != nil {
				t.Fatal(err)
			}
			observer := browserObserver{home: home, sameShell: func(browserProc) bool { return true },
				processes: func(ctx context.Context) (map[int]browserProc, error) {
					calls++
					switch source {
					case "ps":
						return nil, bad
					case "cmdline", "cwd", "exe":
						failure := os.ErrNotExist
						if source == "cwd" {
							failure = syscall.ESRCH
						}
						src := browserReadFailure(t, "/proc/12/"+source, failure, false)
						return parseBrowserPS(ctx, string(data), 501, "linux", 0, src)
					}
					return procs, nil
				},
				shells: func(context.Context) (map[string]int, error) {
					if source == "panes" {
						return nil, bad
					}
					if source == "shell" {
						return map[string]int{"p": 999}, nil
					}
					return panes, nil
				},
				ledger: func() ([]fleet.BrowserJob, error) {
					if source == "ledger" {
						return nil, bad
					}
					return []fleet.BrowserJob{{Pane: "p", ID: "example"}}, nil
				},
				put: func(_ context.Context, key, kind, job, body string) error {
					writes++
					if key != "ops/browsers/sample" || kind != "note" || job != "" {
						t.Fatal("document destination")
					}
					if source == "write" {
						return bad
					}
					last = body
					listing = browserListing{}
					return json.Unmarshal([]byte(body), &listing)
				},
			}
			pass := func(d time.Duration) { t.Helper(); now = now.Add(d); observer.pass(t.Context(), client) }
			check := func(reason string) {
				t.Helper()
				if len(listing.Rows) != 1 || listing.Rows[0].Reason != reason {
					t.Fatalf("want %s, got %+v", reason, listing)
				}
			}
			pass(0)
			for i, setting := range []string{`{"scope":"jobs","other":true}`, `{"scope":"all"}`, `{"scope":"jobs","keep":[{"profile":"here","lane":"example"}]}`, `{"scope":"jobs","keep":[{"profile":"/tmp"}]}`} {
				writeMode0600(t, dir, "browsers.json", setting)
				pass(0)
				pass(0)
				if strings.Count(logs.String(), "invalid browser") != i+1 {
					t.Fatal("warning count")
				}
			}
			if calls != 0 || writes != 0 {
				t.Fatal("disabled observation")
			}
			writeMode0600(t, dir, "browsers.json", `{"scope":"jobs"}`)
			pass(0)
			check("live_pane")
			if listing.Rows[0].Job != "example" {
				t.Fatal("owner job")
			}
			var owner string
			if err := db.db.QueryRow("SELECT owner FROM browser_owners WHERE pid=12").Scan(&owner); err != nil {
				t.Fatal(err)
			}
			if strings.Contains(owner+last+logs.String(), "MARKED_PRIVATE_VALUE") {
				t.Fatal("argument escaped")
			}
			// Source failure must outrank even a newly named profile.
			writeMode0600(t, dir, "browsers.json", `{"scope":"jobs","keep":[{"profile":"/work","lane":"sample"}]}`)
			saved := last
			p := procs[12]
			p.parent = 1
			p.profile = "/work/data"
			procs[12] = p
			for _, failure := range []string{"cmdline", "cwd", "exe", "ps", "panes", "shell", "ledger", "store"} {
				source = failure
				if failure == "store" {
					client.outbox = nil
				}
				pass(5 * time.Minute)
				var savedOwner string
				if err := db.db.QueryRow("SELECT owner FROM browser_owners WHERE pid=12").Scan(&savedOwner); err != nil || savedOwner != owner {
					t.Fatalf("%s changed the saved owner: %v", failure, err)
				}
				if last != saved || writes != 1 {
					t.Fatal(failure)
				}
				client.outbox = db
			}
			writeMode0600(t, dir, "browsers.json", `{"scope":"jobs"}`)
			source = ""
			reopenStore := func() {
				t.Helper()
				if !reopen {
					return
				}
				if err := db.Close(); err != nil {
					t.Fatal(err)
				}
				db, err = OpenStore(path)
				if err != nil {
					t.Fatal(err)
				}
				client.outbox = db
			}
			reopenStore()
			pass(time.Minute)
			check("owner_pane_open")
			pass(time.Minute)
			check("owner_pane_open")
			shell := procs[10]
			shell.browserID = browserSnapshot(t, "linux", 1)[10].browserID
			procs[10] = shell
			pass(5 * time.Minute)
			check("grace")
			reopenStore()
			panes = map[string]int{}
			pass(5 * time.Minute)
			check("grace")
			pass(5 * time.Minute)
			check("owner_gone")
			if listing.WouldQuit != 70*1024 {
				t.Fatal("tree memory")
			}
			p.rss++
			procs[12] = p
			before := writes
			pass(5 * time.Minute)
			if writes != before {
				t.Fatal("memory-only write")
			}
			pass(24 * time.Hour)
			if writes != before+1 {
				t.Fatal("daily refresh")
			}
			delete(procs, 11)
			delete(procs, 13)
			p.browserID = browserSnapshot(t, "linux", 1)[12].browserID
			procs[12] = p
			source = "write"
			pass(5 * time.Minute)
			if !observer.retry {
				t.Fatal("missing retry")
			}
			source = ""
			pass(time.Minute)
			check("not_from_a_job")
			if listing.Rows[0].Pane != "" {
				t.Fatal("reused browser pid inherited owner")
			}
			var count int
			if err := db.db.QueryRow("SELECT count(*) FROM browser_owners").Scan(&count); err != nil || count != 0 {
				t.Fatal("obsolete record")
			}
		})
	}
}

func TestBrowserChromeSwitchValues(t *testing.T) {
	for _, tc := range []struct {
		name string
		argv []string
		want string
	}{
		{"chrome", []string{"chrome", "--user-data-dir=/tmp/a folder"}, "/tmp/a folder"},
		{"chrome", []string{"chrome", "-user-data-dir=/tmp/a folder"}, "/tmp/a folder"},
		{"chrome", []string{"chrome", "--user-data-dir=/tmp/run", "-user-data-dir=/work/protected"}, "/work/protected"},
		{"chrome", []string{"chrome", "-user-data-dir=/work/protected", "--user-data-dir=/tmp/run"}, "/tmp/run"},
		{"chrome", []string{"chrome", "--user-data-dir=/tmp/run", "-user-data-dir", "/tmp/positional"}, ""},
		{"chrome", []string{"chrome", "-user-data-dir", "-user-data-dir=/tmp/selected"}, "/tmp/selected"},
		{"chrome", []string{"chrome", "-user-data-dir=/tmp/run", "--", "-user-data-dir=/tmp/ignored"}, "/tmp/run"},
		{"chrome", []string{"chrome", "---user-data-dir=/tmp/ignored"}, ""},
		{"chrome", []string{"chrome", "user-data-dir=/tmp/ignored"}, ""},
		{"firefox", []string{"firefox", "-user-data-dir=/tmp/ignored"}, ""},
		{"chrome", []string{"chrome", "--user-data-dir=/tmp/run", "--user-data-dir=/work/protected"}, "/work/protected"},
		{"chrome", []string{"chrome", "--user-data-dir=/work/protected", "--user-data-dir=/tmp/run"}, "/tmp/run"},
		{"chrome", []string{"chrome", "--user-data-dir=/work/protected", "--user-data-dir", "/tmp/positional"}, ""},
		{"chrome", []string{"chrome", "--user-data-dir=/tmp/run", "--user-data-dir=/work/protected", "--", "--user-data-dir=/tmp/ignored"}, "/work/protected"},
		{"chrome", []string{"chrome", "--user-data-dir", "/tmp/positional"}, ""},
		{"chrome", []string{"chrome", "--", "--user-data-dir=/tmp/positional"}, ""},
		{"firefox", []string{"firefox", "-profile=/tmp/positional"}, ""},
		{"firefox", []string{"firefox", "--user-data-dir=/tmp/positional"}, ""},
		{"chrome", []string{"chrome", "-profile", "/tmp/positional"}, ""},
		{"chrome", []string{"chrome", "--user-data-dir", "--user-data-dir=/tmp/selected"}, "/tmp/selected"},
		{"firefox", []string{"firefox", "-profile", "/tmp/a folder"}, "/tmp/a folder"},
		{"firefox", []string{"firefox", "--", "-profile", "/tmp/positional"}, ""},
	} {
		if profile := browserProfile(tc.name, tc.argv); profile != tc.want {
			t.Errorf("%s profile %q", tc.name, profile)
		}
	}
}

func TestBrowserLastProfileKeep(t *testing.T) {
	home := t.TempDir()
	protected := filepath.Join(home, "protected")
	pass := browserPass{home: home, now: time.Unix(7200, 0), config: browserConfig{
		Scope: "jobs", Keep: []browserKeep{{Profile: protected, Lane: "sample"}},
	}}
	p := browserFixture(t, "linux")[12]
	for _, prefix := range []string{"-", "--"} {
		p.profile = browserProfile(p.name, []string{"chrome", "--user-data-dir=/tmp/run", prefix + "user-data-dir=" + protected})
		listing := browserListing{}
		listing.add(pass.judge(p, browserOwner{Pane: "p", Gone: pass.now.Add(-browserGrace)}, ""))
		row := listing.Rows[0]
		if row.Reason != "named_by_lane" || row.Verdict != "keep" || listing.WouldQuit != 0 {
			t.Errorf("%s switch: protected browser contributed %d bytes with verdict %s/%s", prefix, listing.WouldQuit, row.Verdict, row.Reason)
		}
	}
}

func TestBrowserLegacyOwner(t *testing.T) {
	for _, scenario := range []string{"open", "new browser", "new shell", "missing shell", "different pane", "key conflict"} {
		t.Run(scenario, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "node.sqlite")
			db, err := OpenStore(path)
			if err != nil {
				t.Fatal(err)
			}
			defer func() { db.Close() }()
			reopen := func() {
				t.Helper()
				if err := db.Close(); err != nil {
					t.Fatal(err)
				}
				db, err = OpenStore(path)
				if err != nil {
					t.Fatal(err)
				}
			}
			procs := browserFixture(t, "linux")
			p := procs[12]
			p.parent = 1
			delete(procs, 11)
			procs[12] = p
			shell := procs[10].browserID
			pass := browserPass{now: p.Started.Add(time.Hour), config: browserConfig{Scope: "jobs"}, shells: map[browserID]string{shell: "p"}}
			if _, err = db.browserOwners(t.Context(), pass, nil, nil); err != nil {
				t.Fatal(err)
			}
			// The previous schema had only started nanoseconds and the shell's
			// JSON pid and UTC timestamp. The browser has lost its parent.
			legacy := map[string]any{"Pane": "p", "Job": "example", "Shell": map[string]any{"pid": shell.PID, "started_at": shell.Started}, "Seen": p.Started}
			started := p.Started.UnixNano()
			switch scenario {
			case "new browser":
				started++
			case "new shell":
				legacy["Shell"] = map[string]any{"pid": shell.PID, "started_at": shell.Started.Add(time.Nanosecond)}
			case "missing shell":
				delete(procs, shell.PID)
				delete(pass.shells, shell)
			case "different pane":
				pass.shells[shell] = "other"
			case "key conflict":
				legacy["LinuxStart"] = "other-boot/123"
			}
			body, err := json.Marshal(legacy)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := db.db.Exec("INSERT INTO browser_owners(pid,started,owner) VALUES(?,?,?)", p.PID, started, string(body)); err != nil {
				t.Fatal(err)
			}
			reopen()
			check := func(reason string) {
				t.Helper()
				_, live := browserTrees(procs, pass.shells)
				owners, err := db.browserOwners(t.Context(), pass, procs, live)
				if err != nil {
					t.Fatal(err)
				}
				owner := owners[p.browserID]
				if got := pass.judge(p, owner, "").Reason; got != reason {
					t.Fatalf("want %s, got %s", reason, got)
				}
			}
			if scenario == "new browser" || scenario == "key conflict" {
				check("not_from_a_job")
				return
			}
			if scenario == "open" {
				check("owner_pane_open")
				var raw string
				if err := db.db.QueryRow("SELECT owner FROM browser_owners WHERE pid=12").Scan(&raw); err != nil {
					t.Fatal(err)
				}
				var saved browserOwner
				if json.Unmarshal([]byte(raw), &saved) != nil || saved.Shell != shell || !strings.Contains(raw, p.LinuxStart) {
					t.Fatal("stable births missing after migration")
				}
				reopen()
				check("owner_pane_open")
				delete(pass.shells, shell)
			}
			check("grace")
			pass.now = pass.now.Add(browserGrace - time.Nanosecond)
			check("grace")
			pass.now = pass.now.Add(time.Nanosecond)
			check("owner_gone")
		})
	}
}

func TestBrowserTreeProfiles(t *testing.T) {
	home := "/home/sample"
	now := time.Date(2027, 1, 1, 0, 0, 0, 0, time.UTC)
	pass := browserPass{home: home, now: now, config: browserConfig{Scope: "jobs", Keep: []browserKeep{{Profile: home + "/protected", Lane: "sample"}}}}
	for _, tc := range []struct {
		profile, reason string
		live            string
		total           int64
	}{
		{"", "default_profile", "", 0},
		{home + "/protected/test", "named_by_lane", "pane", 0},
		{home + "/.config/google-chrome-beta", "default_profile", "", 0},
		{home + "/.config/google-chrome-unstable", "default_profile", "", 0},
		{home + "/custom", "owner_gone", "", 150 * 1024},
	} {
		t.Run(tc.reason, func(t *testing.T) {
			mode := 0
			switch filepath.Base(tc.profile) {
			case "google-chrome-beta":
				mode = 6
			case "google-chrome-unstable":
				mode = 7
			}
			procs := browserSnapshot(t, "linux", mode)
			p := procs[12]
			if mode == 0 {
				p.name = "chrome"
				p.profile = tc.profile
			} else if p.name != "chrome" || p.profile != tc.profile {
				t.Fatal("package executable or switch mismatch")
			}
			procs[12] = p
			root := procs[11]
			root.name, root.profile = "chrome", home+"/root"
			procs[11] = root
			sibling := p
			sibling.PID = 15
			sibling.profile = home + "/custom"
			sibling.rss = 60 * 1024
			procs[15] = sibling
			roots, _ := browserTrees(procs, nil)
			if len(roots) != 1 || roots[0].count != 4 || roots[0].rss != 150*1024 {
				t.Fatalf("tree %+v", roots)
			}
			listing := browserListing{}
			listing.add(pass.judge(roots[0], browserOwner{Pane: "p", Gone: now.Add(-browserGrace)}, tc.live))
			if listing.WouldQuit != tc.total {
				t.Errorf("want %d bytes, got %d", tc.total, listing.WouldQuit)
			}
			row := listing.Rows[0]
			if row.Reason != tc.reason || row.Name != "chrome" || row.Profile != "~/root" {
				t.Fatalf("wrong tree verdict or display %+v", row)
			}
		})
	}
}

func TestBrowserShellRecheck(t *testing.T) {
	home := t.TempDir()
	dir := filepath.Join(home, ".config", "panewire")
	if err := os.MkdirAll(dir, 0700); err != nil {
		t.Fatal(err)
	}
	writeMode0600(t, dir, "browsers.json", `{"scope":"jobs"}`)
	db := NewMemoryStore(t)
	defer db.Close()
	now := time.Date(2027, 1, 2, 0, 0, 0, 0, time.UTC)
	client := &HubClient{machineID: "sample", outbox: db, now: func() time.Time { return now }}
	snapshot, source := browserSample(t, "linux", 0)
	pane := "original"
	var writes int
	var last string
	b := browserObserver{home: home,
		sameShell: func(p browserProc) bool { return source.sameShell(p) },
		processes: func(context.Context) (map[int]browserProc, error) { return snapshot, nil },
		shells: func(context.Context) (map[string]int, error) {
			if pane != "original" {
				_, source = browserSample(t, "linux", 1)
			}
			return map[string]int{pane: 10}, nil
		},
		ledger: func() ([]fleet.BrowserJob, error) { return nil, nil },
		put:    func(_ context.Context, _, _, _, body string) error { writes++; last = body; return nil },
	}
	stored := func() string {
		t.Helper()
		var raw string
		if err := db.db.QueryRow("SELECT owner FROM browser_owners WHERE pid=12").Scan(&raw); err != nil {
			t.Fatal(err)
		}
		return raw
	}
	b.pass(t.Context(), client)
	if writes != 1 || !strings.Contains(last, "original") {
		t.Fatal("initial snapshot")
	}
	record, doc := stored(), last
	pane = "replacement"
	now = now.Add(5 * time.Minute)
	b.pass(t.Context(), client)
	if writes != 1 || last != doc || stored() != record {
		t.Fatal("replacement shell overwrote complete evidence")
	}
}

type browserHerdr func(line string) fleet.Result

func (herdr browserHerdr) Run(_ context.Context, c fleet.Command) fleet.Result {
	return herdr(strings.Join(c.Args, " "))
}

func TestBrowserUnrestoredPaneStartsGrace(t *testing.T) {
	home := t.TempDir()
	dir := filepath.Join(home, ".config", "panewire")
	if err := os.MkdirAll(dir, 0700); err != nil {
		t.Fatal(err)
	}
	writeMode0600(t, dir, "browsers.json", `{"scope":"jobs"}`)
	db := NewMemoryStore(t)
	defer db.Close()
	now := time.Date(2027, 1, 2, 0, 0, 0, 0, time.UTC)
	client := &HubClient{machineID: "sample", outbox: db, now: func() time.Time { return now }}
	procs := browserFixture(t, "linux")
	other := procs[10]
	other.PID, other.parent = 20, 1
	procs[20] = other
	unrestored := false
	app := &fleet.App{Runner: browserHerdr(func(line string) fleet.Result {
		switch {
		case line == "pane list":
			return fleet.Result{Out: `{"result":{"panes":[{"pane_id":"p"},{"pane_id":"q"}]}}`}
		case line == "pane process-info --pane p" && unrestored:
			return fleet.Result{Code: 1, Err: `{"error":{"code":"pane_not_found"}}`}
		case line == "pane process-info --pane p":
			return fleet.Result{Out: `{"result":{"process_info":{"shell_pid":10,"foreground_processes":[]}}}`}
		case line == "pane process-info --pane q":
			return fleet.Result{Out: `{"result":{"process_info":{"shell_pid":20,"foreground_processes":[]}}}`}
		case line == "pane get p" && unrestored:
			return fleet.Result{Out: `{"result":{"pane":{"pane_id":"p","restore_error":"Saved directory is unavailable."}}}`}
		}
		return fleet.Result{Code: 1, Err: "unexpected call"}
	})}
	var listing browserListing
	var writes int
	b := browserObserver{home: home,
		sameShell: func(browserProc) bool { return true },
		processes: func(context.Context) (map[int]browserProc, error) { return procs, nil },
		shells:    app.BrowserShells,
		ledger:    func() ([]fleet.BrowserJob, error) { return nil, nil },
		put: func(_ context.Context, _, _, _, body string) error {
			writes++
			listing = browserListing{}
			return json.Unmarshal([]byte(body), &listing)
		},
	}
	b.pass(t.Context(), client)
	if writes != 1 || len(listing.Rows) != 1 || listing.Rows[0].Reason != "live_pane" || listing.Rows[0].Pane != "p" {
		t.Fatalf("writes %d, listing %+v", writes, listing)
	}
	unrestored = true
	now = now.Add(5 * time.Minute)
	b.pass(t.Context(), client)
	if writes != 2 || len(listing.Rows) != 1 || listing.Rows[0].Reason != "grace" || listing.Rows[0].Pane != "p" {
		t.Fatalf("writes %d, listing %+v", writes, listing)
	}
	var raw string
	if err := db.db.QueryRow("SELECT owner FROM browser_owners WHERE pid=12").Scan(&raw); err != nil {
		t.Fatal(err)
	}
	var owner browserOwner
	if err := json.Unmarshal([]byte(raw), &owner); err != nil || owner.Pane != "p" || !owner.Gone.Equal(now) {
		t.Fatalf("owner %+v %v", owner, err)
	}
}

func TestBrowserFailedPassLog(t *testing.T) {
	var logs bytes.Buffer
	old := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&logs, nil)))
	defer slog.SetDefault(old)
	home := t.TempDir()
	dir := filepath.Join(home, ".config", "panewire")
	if err := os.MkdirAll(dir, 0700); err != nil {
		t.Fatal(err)
	}
	db := NewMemoryStore(t)
	defer db.Close()
	now := time.Date(2027, 1, 2, 0, 0, 0, 0, time.UTC)
	client := &HubClient{machineID: "sample", outbox: db, now: func() time.Time { return now }}
	var step string
	bad := errors.New("MARKED_PRIVATE_VALUE")
	b := browserObserver{home: home,
		sameShell: func(browserProc) bool { return true },
		processes: func(context.Context) (map[int]browserProc, error) {
			if step == "processes" {
				return nil, bad
			}
			return map[int]browserProc{}, nil
		},
		shells: func(context.Context) (map[string]int, error) {
			switch step {
			case "panes":
				return nil, &fleet.BrowserPaneError{Pane: "p", Code: "pane_not_found", Err: bad}
			case "pane list":
				return nil, bad
			case "shell_changed":
				return map[string]int{"p": 999}, nil
			}
			return nil, nil
		},
		ledger: func() ([]fleet.BrowserJob, error) {
			if step == "ledger" {
				return nil, bad
			}
			return nil, nil
		},
		put: func(context.Context, string, string, string, string) error { return nil },
	}
	// pass runs n passes a minute apart and returns what they logged.
	pass := func(failing string, n int) string {
		t.Helper()
		step = failing
		client.outbox = db
		if failing == "store" {
			client.outbox = nil
		}
		logs.Reset()
		for range n {
			now = now.Add(time.Minute)
			b.pass(t.Context(), client)
		}
		return logs.String()
	}
	silent := func(failing string, n int) {
		t.Helper()
		if got := pass(failing, n); got != "" {
			t.Fatalf("%d %q passes logged %s", n, failing, got)
		}
	}
	one := func(failing string, want ...string) {
		t.Helper()
		got := pass(failing, 1)
		if strings.Count(got, "\n") != 1 || strings.Contains(got, "MARKED_PRIVATE_VALUE") {
			t.Fatalf("%q logged %q", failing, got)
		}
		for _, part := range want {
			if !strings.Contains(got, part) {
				t.Fatalf("%q logged %q, want %s", failing, got, part)
			}
		}
	}

	// No setting file: nothing is observed or logged.
	silent("processes", 10)

	writeMode0600(t, dir, "browsers.json", `{"scope":"jobs"}`)
	silent("processes", 4)
	silent("", 1) // A working pass before the warning ends the run silently.
	silent("processes", 4)
	one("processes", "level=WARN", "step=processes")
	silent("processes", 10)
	one("panes", "level=WARN", "step=panes", "pane=p", "code=pane_not_found")
	silent("panes", 10)
	one("shell_changed", "level=WARN", "step=shell_changed")
	one("ledger", "level=WARN", "step=ledger")
	one("store", "level=WARN", "step=store")
	one("pane list", "level=WARN", "step=panes", `pane=""`, `code=""`)
	now = now.Add(24*time.Hour - 2*time.Minute)
	silent("pane list", 1)
	one("pane list", "level=WARN", "step=panes")
	one("", "level=INFO", "works again")
	silent("", 1)

	// Removing the setting forgets the run.
	silent("ledger", 4)
	if err := os.Remove(filepath.Join(dir, "browsers.json")); err != nil {
		t.Fatal(err)
	}
	silent("ledger", 1)
	writeMode0600(t, dir, "browsers.json", `{"scope":"jobs"}`)
	silent("ledger", 4)
	one("ledger", "level=WARN", "step=ledger")
}
