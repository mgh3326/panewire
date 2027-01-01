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
	// Linux boot ID and stat start ticks survive wall clock steps. This
	// local key is saved with owners and omitted from the listing.
	LinuxStart string    `json:"linux_start,omitempty"`
	PID        int       `json:"pid"`
	Started    time.Time `json:"started_at"`
}

type browserProc struct {
	uid int
	// Only roots receive this evidence. Each matching descendant contributes
	// protection even though the listing displays only the root's fields.
	members []browserProc
	browserID
	parent                   int
	rss                      int64
	name, kind, profile, cwd string
	count                    int
}

var browserNames = []string{"Google Chrome for Testing", "Google Chrome", "Chromium", "chrome", "chromium", "chrome-headless-shell", "Microsoft Edge", "msedge", "Brave Browser", "firefox"}

type browserIdentity struct {
	started     time.Time
	parent, uid int
	ticks       uint64
	skip        bool
}

type browserSource struct {
	link       func(string) (string, error)
	read       func(string) ([]byte, error)
	cwd        func(context.Context, int64) (string, error)
	darwinInfo func(int) (browserIdentity, error)
	darwinArgs func(int) ([]byte, error)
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
type browserBoot struct {
	epoch time.Time
	id    string
}

func readBrowserBoot(read func(string) ([]byte, error)) (browserBoot, error) {
	raw, err := read("/proc/sys/kernel/random/boot_id")
	if err != nil {
		return browserBoot{}, err
	}
	id := strings.TrimSpace(string(raw))
	if id == "" {
		return browserBoot{}, errors.New("missing boot id")
	}
	data, err := read("/proc/stat")
	if err != nil {
		return browserBoot{}, err
	}
	for line := range strings.SplitSeq(string(data), "\n") {
		if value, ok := strings.CutPrefix(line, "btime "); ok {
			seconds, err := strconv.ParseInt(value, 10, 64)
			if err != nil {
				return browserBoot{}, err
			}
			return browserBoot{epoch: time.Unix(seconds, 0).UTC(), id: id}, nil
		}
	}
	return browserBoot{}, errors.New("missing boot time")
}

// /proc/stat supplies the display epoch. It can change after a clock
// correction, so only the boot ID and unadjusted ticks identify a birth.
func (source browserSource) linuxIdentity(pid int, boot browserBoot) (browserIdentity, error) {
	dir := filepath.Join("/proc", strconv.Itoa(pid))
	raw, err := source.read(filepath.Join(dir, "stat"))
	if err != nil {
		return browserIdentity{}, err
	}
	// comm may contain whitespace and closing parentheses.
	stat := string(raw)
	end := strings.LastIndexByte(stat, ')')
	fields := strings.Fields(stat[end+1:])
	if end < 0 || len(fields) < 20 || !strings.HasPrefix(stat, strconv.Itoa(pid)+" (") {
		return browserIdentity{}, errors.New("incomplete process stat")
	}
	parent, err := strconv.Atoi(fields[1])
	if err != nil {
		return browserIdentity{}, err
	}
	ticks, err := strconv.ParseUint(fields[19], 10, 64)
	if err != nil {
		return browserIdentity{}, err
	}
	flags, err := strconv.ParseUint(fields[6], 10, 64)
	if err != nil {
		return browserIdentity{}, err
	}
	// Zombies and kernel threads have no executable link.
	if fields[0] == "Z" || flags&0x00200000 != 0 {
		return browserIdentity{skip: true}, nil
	}
	status, err := source.read(filepath.Join(dir, "status"))
	if err != nil {
		return browserIdentity{}, err
	}
	for line := range strings.SplitSeq(string(status), "\n") {
		if !strings.HasPrefix(line, "Uid:") {
			continue
		}
		var real, effective int
		if _, err := fmt.Sscanf(line, "Uid: %d %d", &real, &effective); err != nil {
			return browserIdentity{}, err
		}
		return browserIdentity{parent: parent, uid: effective, ticks: ticks, started: boot.epoch.Add(time.Duration(ticks) * (time.Second / 100))}, nil
	}
	return browserIdentity{}, errors.New("missing effective uid")
}

func (source browserSource) identity(pid int, boot browserBoot) (browserIdentity, error) {
	if source.darwinInfo != nil {
		return source.darwinInfo(pid)
	}
	return source.linuxIdentity(pid, boot)
}

// Pane lookup returns just a pid. Bind it only if the kernel still
// identifies the same shell after that lookup. A pass cannot span boots,
// so use the boot ID from its own snapshot with the freshly read ticks.
func (source browserSource) sameShell(p browserProc) bool {
	current, err := source.identity(p.PID, browserBoot{})
	if err != nil || current.skip || current.uid != p.uid {
		return false
	}
	if source.darwinInfo != nil {
		return current.started.Equal(p.Started)
	}
	boot, _, ok := strings.Cut(p.LinuxStart, "/")
	return ok && boot != "" && p.LinuxStart == boot+"/"+strconv.FormatUint(current.ticks, 10)
}

// Discard command lines at the input boundary. Only an allowlisted
// executable, a tool match and the profile folder survive parsing.
func parseBrowserPS(ctx context.Context, data string, uid int, platform string, scannerPID int, source browserSource) (map[int]browserProc, error) {
	var boot browserBoot
	var err error
	if platform == "linux" {
		boot, err = readBrowserBoot(source.read)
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
		before, err := source.identity(pid, boot)
		if err != nil {
			return nil, err
		}
		if before.skip {
			continue
		}
		if before.parent != parent || before.uid != user || before.started.UTC().Truncate(time.Second) != started {
			return nil, fmt.Errorf("process %d changed since ps: parent %d/%d UID %d/%d started %v/%v", pid, before.parent, parent, before.uid, user, before.started, started)
		}
		id := browserID{PID: pid, Started: before.started.UTC()}
		if platform == "linux" {
			id.LinuxStart = boot.id + "/" + strconv.FormatUint(before.ticks, 10)
			dir := filepath.Join("/proc", strconv.Itoa(pid))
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
		p := browserProc{browserID: id, uid: before.uid, parent: before.parent, rss: rss * 1024, count: 1}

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
		// The executable, argv and cwd were addressed by pid. Reject the
		// whole snapshot if the kernel evidence changed around those reads.
		after, err := source.identity(pid, boot)
		if err != nil {
			return nil, err
		}
		if after != before {
			return nil, errors.New("process changed during observation")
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
	execPath, raw, ok := bytes.Cut(raw[4:], []byte{0})
	if !ok || argc < 1 || argc > len(raw) {
		return nil, invalid
	}
	// XNU exec_extract_strings pads the saved executable (including
	// its terminator) to the process pointer width. Current macOS is
	// 64-bit. Further NULs belong to argv, including an empty argv[0].
	padding := (-(len(execPath) + 1)) & 7
	if len(raw) <= padding || !bytes.Equal(raw[:padding], make([]byte, padding)) {
		return nil, invalid
	}
	raw = raw[padding:]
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

const (
	playwrightMCP = "@playwright/mcp"
	devtoolsMCP   = "chrome-devtools-mcp"
)

func browserTool(args []string) bool {
	for _, arg := range args {
		if browserToolName(arg) != "" {
			return true
		}
	}
	return false
}

func browserToolName(arg string) string {
	// Accept package names, versioned packages and paths to their scripts.
	for _, tool := range []string{playwrightMCP, devtoolsMCP, "puppeteer"} {
		left, right, found := strings.Cut(arg, tool)
		if found && (left == "" || strings.HasSuffix(left, "/") || strings.HasSuffix(left, "=")) && (right == "" || strings.HasPrefix(right, "/") || strings.HasPrefix(right, "@") || strings.HasPrefix(right, ".")) {
			return tool
		}
	}
	return ""
}

// Stop at the first entry point. Unknown option arity, eval and command
// strings cannot establish where the tool's own arguments begin.
func nodeScript(args []string) []string {
	for len(args) > 0 && strings.HasPrefix(args[0], "-") {
		arg := args[0]
		args = args[1:]
		if arg == "--" {
			return args
		}
		option, _, inline := strings.Cut(arg, "=")
		switch option {
		case "--no-warnings", "--trace-warnings", "--enable-source-maps", "--no-deprecation",
			"--preserve-symlinks", "--preserve-symlinks-main", "--expose-gc",
			"--inspect", "--inspect-brk", "--inspect-wait":
			// An optional inspector address attaches with '='.
		case "-r", "--require", "--import", "--loader", "--experimental-loader",
			"-C", "--conditions", "--inspect-port", "--title", "--max-old-space-size":
			if !inline && len(args) > 0 {
				args = args[1:]
			}
		default:
			return nil
		}
	}
	return args
}

// npm accepts options on either side of exec (alias x). A package
// supplied by --package only changes PATH and does not identify the CLI.
func npmExecTarget(args []string) []string {
	seenExec := false
	for len(args) > 0 {
		option, _, inline := strings.Cut(args[0], "=")
		switch option {
		case "--":
			if !seenExec || args[0] != "--" {
				return nil
			}
			return args[1:]
		case "-y", "--yes", "--no", "--no-yes", "--silent", "--offline", "--prefer-offline", "--workspaces":
		case "-w", "--workspace", "--prefix", "--cache", "--registry", "--loglevel":
			if !inline {
				if len(args) < 2 {
					return nil
				}
				args = args[1:]
			}
		default:
			if seenExec {
				return args
			}
			if args[0] != "exec" && args[0] != "x" {
				return nil
			}
			seenExec = true
		}
		args = args[1:]
	}
	return nil
}

// A tool name anywhere earns a row. Only a known CLI in command position
// may supply a profile, including when the value is attached with '='.
func browserToolOptions(name string, args []string) ([]string, bool) {
	if name == "node" {
		args = nodeScript(args)
		if len(args) == 0 {
			return nil, false
		}
		script := "/" + args[0]
		switch {
		case strings.HasSuffix(script, "/"+playwrightMCP+"/cli.js"):
			return args[1:], true
		case strings.HasSuffix(script, "/"+devtoolsMCP+"/build/src/index.js"),
			strings.HasSuffix(script, "/"+devtoolsMCP+"/build/src/bin/chrome-devtools-mcp.js"):
			return args[1:], false
		case strings.HasSuffix(script, "/npm/bin/npm-cli.js"):
			args = args[1:]
		default:
			return nil, false
		}
	}
	command := npmExecTarget(args)
	if len(command) == 0 {
		return nil, false
	}
	for _, pkg := range []string{playwrightMCP, devtoolsMCP} {
		version, versioned := strings.CutPrefix(command[0], pkg+"@")
		if command[0] == pkg || versioned && version != "" && !strings.ContainsAny(version, "/:@") {
			return command[1:], pkg == playwrightMCP
		}
	}
	return nil, false
}

func browserProfile(name string, args []string) string {
	flag := "--user-data-dir"
	if name == "firefox" {
		flag = "-profile"
	}
	if len(args) == 0 {
		return ""
	}
	args = args[1:]
	separate := name == "firefox"
	if name == "node" || name == "npm" {
		args, separate = browserToolOptions(name, args)
	}
	for i, arg := range args {
		if arg == "--" {
			break
		}
		if value, ok := strings.CutPrefix(arg, flag+"="); ok {
			return value
		}
		if arg != flag {
			continue
		}
		// Chromium treats a bare switch as empty. The next token may
		// be a private positional URL. Only consume separate values for
		// a command that declares this form before the switch.
		if !separate {
			return ""
		}
		if i+1 < len(args) && !strings.HasPrefix(args[i+1], "-") {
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
		if p.kind != "" && p.PID != root.PID {
			row.members = append(row.members, p)
		}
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
