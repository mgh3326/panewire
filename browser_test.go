package panewire

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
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
	shell := browserID{1, born.Add(-time.Second)}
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
		{"unreadable", "jobs", "", open, true, true, false, nil},
		{"named_by_lane", "jobs", alias + "/safe/data", open, true, true, false, nil},
		{"live_pane", "jobs", "", open, true, true, false, nil},
		{"owner_pane_open", "jobs", "", recent, false, true, false, nil},
		{"grace", "jobs", "", recent, false, false, false, nil},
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
			p := browserProc{browserID: browserID{3, born}, name: "chrome", kind: "browser", profile: tc.profile, cwd: work + "shop"}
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
				if _, err := (*Store)(nil).browserOwners(t.Context(), pass, nil, nil); err == nil {
					t.Fatal("accepted unavailable store")
				}
				return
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
	data, err := os.ReadFile("testdata/browser_" + platform + ".txt")
	if err != nil {
		t.Fatal(err)
	}
	link := func(path string) (string, error) {
		if strings.HasSuffix(path, "/cwd") {
			return "/work/sample", nil
		}
		return map[string]string{"/proc/10/exe": "/bin/bash", "/proc/11/exe": "/bin/node", "/proc/12/exe": "/bin/chrome-headless-shell", "/proc/13/exe": "/bin/helper", "/proc/14/exe": "/bin/firefox"}[path], nil
	}
	read := func(path string) ([]byte, error) {
		if path == "/proc/11/cmdline" {
			return []byte("node\x00@playwright/mcp\x00--other=MARKED_PRIVATE_VALUE\x00"), nil
		}
		return []byte("chrome-headless-shell\x00--user-data-dir=/tmp/a folder\x00"), nil
	}
	cwd := func(context.Context, int64) (string, error) { return "/work/sample", nil }
	procs, err := parseBrowserPS(t.Context(), string(data), 501, platform, link, read, cwd)
	if err != nil {
		t.Fatal(err)
	}
	return procs
}

func TestBrowserPS(t *testing.T) {
	for _, platform := range []string{"linux", "macos"} {
		procs := browserFixture(t, platform)
		rows, live := browserTrees(procs, map[browserID]string{procs[10].browserID: "p"})
		if len(procs) != 4 || len(rows) != 1 || rows[0].PID != 11 || rows[0].rss != 90*1024 || rows[0].count != 3 || live[rows[0].browserID] != "p" {
			t.Fatalf("%s tree %+v", platform, rows)
		}
		if platform == "macos" && (rows[0].name != "Google Chrome" || rows[0].profile != "/tmp/sample" || procs[13].profile != "/tmp/example") {
			t.Fatal("bundle or profile")
		}
		if platform == "linux" && (rows[0].name != "node" || procs[12].name != "chrome-headless-shell" || procs[12].profile != "/tmp/a folder") {
			t.Fatal("proc executable or arguments")
		}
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
			observer := browserObserver{home: home,
				processes: func(context.Context) (map[int]browserProc, error) {
					calls++
					if source == "ps" {
						return nil, bad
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
			if err := db.db.QueryRow("SELECT owner FROM browser_owners WHERE pid=11").Scan(&owner); err != nil {
				t.Fatal(err)
			}
			if strings.Contains(owner+last+logs.String(), "MARKED_PRIVATE_VALUE") {
				t.Fatal("argument escaped")
			}
			// Source failure must outrank even a newly named profile.
			writeMode0600(t, dir, "browsers.json", `{"scope":"jobs","keep":[{"profile":"/work","lane":"sample"}]}`)
			saved := last
			p := procs[11]
			p.parent = 1
			p.profile = "/work/data"
			procs[11] = p
			for _, failure := range []string{"ps", "panes", "shell", "ledger", "store"} {
				source = failure
				if failure == "store" {
					client.outbox = nil
				}
				pass(5 * time.Minute)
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
			shell.Started = shell.Started.Add(time.Hour)
			procs[10] = shell
			pass(5 * time.Minute)
			check("grace")
			reopenStore()
			panes = map[string]int{}
			pass(5 * time.Minute)
			check("grace")
			pass(5 * time.Minute)
			check("owner_gone")
			if listing.WouldQuit != 90*1024 {
				t.Fatal("tree memory")
			}
			p.rss++
			procs[11] = p
			before := writes
			pass(5 * time.Minute)
			if writes != before {
				t.Fatal("memory-only write")
			}
			pass(24 * time.Hour)
			if writes != before+1 {
				t.Fatal("daily refresh")
			}
			delete(procs, 12)
			delete(procs, 13)
			p.Started = now
			procs[11] = p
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
