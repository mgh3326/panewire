package panewire

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"time"
)

type browserID struct {
	PID     int       `json:"pid"`
	Started time.Time `json:"started_at"`
}

type browserProc struct {
	browserID
	parent                   int
	rss                      int64
	name, kind, profile, cwd string
	count                    int
}

var browserNames = []string{"Google Chrome for Testing", "Google Chrome", "Chromium", "chrome", "chromium", "chrome-headless-shell", "Microsoft Edge", "msedge", "Brave Browser", "firefox"}

func observeBrowsers(ctx context.Context) (map[int]browserProc, error) {
	ctx, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()
	columns := "uid=,pid=,ppid=,lstart=,rss=,comm="
	if runtime.GOOS == "darwin" {
		columns += ",ruid=,args="
	}
	cmd := exec.CommandContext(ctx, "ps", "-ww", "-axo", columns)
	cmd.Env = []string{"LC_ALL=C", "TZ=UTC"}
	data, err := cmd.Output()
	if err != nil {
		return nil, err
	}
	return parseBrowserPS(ctx, string(data), os.Getuid(), runtime.GOOS, os.Readlink, os.ReadFile, stallProcCWD)
}

// Discard the command line at the input boundary. Only an allowlisted
// executable, a tool match and the profile folder survive parsing.
func parseBrowserPS(ctx context.Context, data string, uid int, platform string, link func(string) (string, error), read func(string) ([]byte, error), cwd func(context.Context, int64) (string, error)) (map[int]browserProc, error) {
	procs := map[int]browserProc{}
	for line := range strings.SplitSeq(data, "\n") {
		if strings.TrimSpace(line) == "" {
			continue
		}
		var user, pid, parent int
		var rss int64
		var day, month, date, clock, year string
		n, err := fmt.Sscan(line, &user, &pid, &parent, &day, &month, &date, &clock, &year, &rss)
		if err != nil || n != 9 || pid < 0 || rss < 0 {
			return nil, errors.New("invalid process row")
		}
		if user != uid || pid == 0 {
			continue
		}
		started, err := time.Parse("Mon Jan 2 15:04:05 2006", strings.Join([]string{day, month, date, clock, year}, " "))
		if err != nil || procs[pid].PID != 0 {
			return nil, errors.New("invalid process identity")
		}
		p := browserProc{browserID: browserID{pid, started}, parent: parent, rss: rss * 1024, count: 1}
		var name string
		var args []string
		if platform == "linux" {
			dir := filepath.Join("/proc", strconv.Itoa(pid))
			exe, err := link(filepath.Join(dir, "exe"))
			if err != nil && !errors.Is(err, os.ErrNotExist) {
				return nil, err
			}
			name = filepath.Base(strings.TrimSuffix(exe, " (deleted)"))
			if slices.Contains(browserNames, name) || name == "node" || name == "npm" {
				raw, err := read(filepath.Join(dir, "cmdline"))
				if err != nil {
					return nil, err
				}
				args = strings.Split(strings.TrimSuffix(string(raw), "\x00"), "\x00")
			}
		} else {
			for range 9 {
				_, line, _ = strings.Cut(strings.TrimSpace(line), " ")
			}
			name, args = browserMacCommand(strings.TrimSpace(line))
		}
		switch {
		case slices.Contains(browserNames, name):
			p.kind = "browser"
		case (name == "node" || name == "npm") && browserTool(args):
			p.kind = "tool"
		}
		if p.kind != "" {
			p.name = name
			p.profile = browserProfile(name, args)
			if platform == "linux" {
				p.cwd, err = link(fmt.Sprintf("/proc/%d/cwd", pid))
			} else {
				p.cwd, err = cwd(ctx, int64(pid))
			}
			if err != nil || !filepath.IsAbs(p.cwd) {
				return nil, errors.New("browser working folder unreadable")
			}
			if p.profile != "" && !filepath.IsAbs(p.profile) {
				p.profile = filepath.Join(p.cwd, p.profile)
			}
		}
		procs[pid] = p
	}
	if len(procs) == 0 {
		return nil, errors.New("empty process list")
	}
	return procs, nil
}

// The numeric real uid between comm and argv delimits bundle paths
// containing spaces. Never infer the executable from a later argument.
func browserMacCommand(line string) (string, []string) {
	fields := strings.Fields(line)
	for i, field := range fields {
		if _, err := strconv.Atoi(field); err != nil {
			continue
		}
		return filepath.Base(strings.Join(fields[:i], " ")), fields[i+1:]
	}
	return "", nil
}

func browserTool(args []string) bool {
	for _, arg := range args {
		// Accept package names, versioned packages and paths to their scripts.
		for _, tool := range []string{"@playwright/mcp", "chrome-devtools-mcp", "puppeteer"} {
			left, right, found := strings.Cut(arg, tool)
			if found && (left == "" || strings.HasSuffix(left, "/") || strings.HasSuffix(left, "=")) && (right == "" || strings.HasPrefix(right, "/") || strings.HasPrefix(right, "@") || strings.HasPrefix(right, ".")) {
				return true
			}
		}
	}
	return false
}

func browserProfile(name string, args []string) string {
	flag := "--user-data-dir"
	if name == "firefox" {
		flag = "-profile"
	}
	for i, arg := range args {
		if value, ok := strings.CutPrefix(arg, flag+"="); ok {
			return value
		}
		if arg == flag && i+1 < len(args) && !strings.HasPrefix(args[i+1], "-") {
			return args[i+1]
		}
	}
	return ""
}

// A descendant belongs to the outermost match, including through nonmatching
// helpers. Reject edges to a newer process (a recycled parent pid).
func browserTrees(procs map[int]browserProc, shells map[browserID]string) ([]browserProc, map[browserID]string) {
	roots := map[browserID]browserProc{}
	live := map[browserID]string{}
	for _, p := range procs {
		var root browserProc
		var pane string
		cur := p
		for depth := 0; cur.PID > 0 && depth < len(procs); depth++ {
			if cur.kind != "" {
				root = cur
			}
			if pane == "" {
				pane = shells[cur.browserID]
			}
			parent := procs[cur.parent]
			if parent.Started.After(cur.Started) || parent.PID == cur.PID {
				break
			}
			cur = parent
		}
		if root.PID == 0 {
			continue
		}
		row, ok := roots[root.browserID]
		if !ok {
			row = root
			row.rss = 0
			row.count = 0
		}
		row.rss += p.rss
		row.count++
		roots[root.browserID] = row
		if p.PID == root.PID {
			live[root.browserID] = pane
		}
	}
	rows := make([]browserProc, 0, len(roots))
	for _, row := range roots {
		rows = append(rows, row)
	}
	slices.SortFunc(rows, func(a, b browserProc) int { return a.PID - b.PID })
	return rows, live
}
