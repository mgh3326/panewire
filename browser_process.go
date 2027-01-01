package panewire

import (
	"bytes"
	"context"
	"encoding/binary"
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

	"github.com/mgh3326/panewire/internal/cmdoutput"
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

type browserSource struct {
	link        func(string) (string, error)
	read        func(string) ([]byte, error)
	cwd         func(context.Context, int64) (string, error)
	darwinStart func(int) (time.Time, error)
	darwinArgs  func(int) ([]byte, error)
}

func observeBrowsers(ctx context.Context) (map[int]browserProc, error) {
	ctx, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, "ps", "-ww", "-axo", "uid=,pid=,ppid=,lstart=,rss=,comm=")
	cmd.Env = []string{"LC_ALL=C", "TZ=UTC"}
	data, _, err := cmdoutput.Run(cmd)
	if err != nil {
		return nil, err
	}
	// The snapshot includes ps itself, which has exited by construction.
	return parseBrowserPS(ctx, string(data), os.Getuid(), runtime.GOOS, cmd.Process.Pid, systemBrowserSource())
}

// Linux stat field 22 is measured in USER_HZ (100 ticks per second).
// Anchor it to the kernel boot time rather than the observer's lifetime.
func browserBoot(read func(string) ([]byte, error)) (time.Time, error) {
	data, err := read("/proc/stat")
	if err != nil {
		return time.Time{}, err
	}
	for line := range strings.SplitSeq(string(data), "\n") {
		if value, ok := strings.CutPrefix(line, "btime "); ok {
			seconds, err := strconv.ParseInt(value, 10, 64)
			if err != nil {
				return time.Time{}, err
			}
			return time.Unix(seconds, 0).UTC(), nil
		}
	}
	return time.Time{}, errors.New("missing boot time")
}

func linuxBrowserStart(dir string, boot time.Time, source browserSource) (time.Time, bool, error) {
	raw, err := source.read(filepath.Join(dir, "stat"))
	if err != nil {
		return time.Time{}, false, err
	}
	// comm can itself contain spaces and right parentheses.
	tail := string(raw)
	end := strings.LastIndexByte(tail, ')')
	fields := strings.Fields(tail[end+1:])
	if end < 0 || len(fields) < 20 {
		return time.Time{}, false, errors.New("incomplete process stat")
	}
	ticks, err := strconv.ParseInt(fields[19], 10, 64)
	if err != nil || ticks < 0 {
		return time.Time{}, false, errors.New("invalid process birth")
	}
	flags, err := strconv.ParseUint(fields[6], 10, 64)
	if err != nil {
		return time.Time{}, false, err
	}
	// Zombies and kernel threads have no executable link.
	return boot.Add(time.Duration(ticks) * (time.Second / 100)), fields[0] == "Z" || flags&0x00200000 != 0, nil
}

// Discard command lines at the input boundary. Only an allowlisted
// executable, a tool match and the profile folder survive parsing.
func parseBrowserPS(ctx context.Context, data string, uid int, platform string, scannerPID int, source browserSource) (map[int]browserProc, error) {
	var boot time.Time
	var err error
	if platform == "linux" {
		boot, err = browserBoot(source.read)
		if err != nil {
			return nil, err
		}
	}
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
		if user != uid || pid == 0 || pid == scannerPID {
			continue
		}
		started, err := time.Parse("Mon Jan 2 15:04:05 2006", strings.Join([]string{day, month, date, clock, year}, " "))
		if err != nil || procs[pid].PID != 0 {
			return nil, errors.New("invalid process identity")
		}
		var name string
		var args []string
		var birth time.Time
		if platform == "linux" {
			dir := filepath.Join("/proc", strconv.Itoa(pid))
			var skip bool
			birth, skip, err = linuxBrowserStart(dir, boot, source)
			if err != nil {
				return nil, err
			}
			if skip {
				continue
			}
			exe, err := source.link(filepath.Join(dir, "exe"))
			if err != nil {
				return nil, err
			}
			name = filepath.Base(strings.TrimSuffix(exe, " (deleted)"))
			if browserCandidate(name) {
				raw, err := source.read(filepath.Join(dir, "cmdline"))
				if err != nil {
					return nil, err
				}
				args = strings.Split(strings.TrimSuffix(string(raw), "\x00"), "\x00")
			}
		} else {
			birth, err = source.darwinStart(pid)
			if err != nil {
				return nil, err
			}
			for range 9 {
				_, line, _ = strings.Cut(strings.TrimSpace(line), " ")
			}
			name = filepath.Base(strings.TrimSpace(line))
			if browserCandidate(name) {
				raw, err := source.darwinArgs(pid)
				if err != nil {
					return nil, err
				}
				args, err = browserDarwinArgv(raw)
				if err != nil {
					return nil, err
				}
			}
		}
		if birth.UTC().Truncate(time.Second) != started {
			return nil, errors.New("process changed during observation")
		}
		p := browserProc{browserID: browserID{pid, birth.UTC()}, parent: parent, rss: rss * 1024, count: 1}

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
				p.cwd, err = source.link(fmt.Sprintf("/proc/%d/cwd", pid))
			} else {
				p.cwd, err = source.cwd(ctx, int64(pid))
			}
			if err != nil || !filepath.IsAbs(p.cwd) {
				return nil, errors.New("browser working folder unreadable")
			}
			if p.profile != "" && !filepath.IsAbs(p.profile) {
				p.profile = p.cwd + "/" + p.profile
			}
		}
		procs[pid] = p
	}
	if len(procs) == 0 {
		return nil, errors.New("empty process list")
	}
	return procs, nil
}

func browserCandidate(name string) bool {
	return slices.Contains(browserNames, name) || name == "node" || name == "npm"
}

// KERN_PROCARGS2 starts with argc, the executable and NUL padding.
// Stop at argc even if the kernel returned more bytes after argv.
func browserDarwinArgv(raw []byte) ([]string, error) {
	invalid := errors.New("incomplete process arguments")
	if len(raw) < 4 {
		return nil, invalid
	}
	argc := int(binary.NativeEndian.Uint32(raw))
	_, raw, ok := bytes.Cut(raw[4:], []byte{0})
	if !ok || argc < 1 || argc > len(raw) {
		return nil, invalid
	}
	raw = bytes.TrimLeft(raw, "\x00")
	var args []string
	for range argc {
		arg, rest, ok := bytes.Cut(raw, []byte{0})
		if !ok {
			return nil, invalid
		}
		args = append(args, string(arg))
		raw = rest
	}
	return args, nil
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
		// A matching descendant can become a root after its wrapper exits.
		if p.kind != "" {
			live[p.browserID] = pane
		}
	}
	rows := make([]browserProc, 0, len(roots))
	for _, row := range roots {
		rows = append(rows, row)
	}
	slices.SortFunc(rows, func(a, b browserProc) int { return a.PID - b.PID })
	return rows, live
}
