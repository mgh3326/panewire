package panewire

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"syscall"
	"time"
)

const releaseObserveLimit = 12 * time.Second

func releaseServiceBaseline(ctx context.Context, targets []releaseServiceTarget, selector string) ([]releaseServiceProcess, error) {
	ctx, cancel := context.WithTimeout(ctx, releaseObserveLimit)
	defer cancel()
	baseline := make([]releaseServiceProcess, 0, len(targets))
	for _, target := range targets {
		service := releaseManagedService{target: target, selector: selector, run: runReleaseManager}
		instance, err := service.process(ctx)
		if err == nil {
			instance, err = releaseProcessGeneration(ctx, service, instance)
		}
		if err != nil {
			return nil, err
		}
		if instance.PID <= 0 || !instance.Ready {
			return nil, errors.New("incumbent service identity unavailable")
		}
		matches, err := releaseProcessMatches(ctx, service, instance.PID, selector)
		if err != nil {
			return nil, err
		}
		if !matches || !releaseLocalReadiness(ctx, target.Socket, instance.PID) {
			return nil, errors.New("incumbent service identity unavailable")
		}
		baseline = append(baseline, instance)
	}
	return baseline, nil
}

// The local daemon's harmless unknown-op response proves that its command
// loop can answer. Peer credentials bind the reply to the exact service PID.
func releaseLocalReadiness(parent context.Context, socket string, pid int) bool {
	ctx, cancel := context.WithTimeout(parent, time.Second)
	defer cancel()
	conn, err := (&net.Dialer{}).DialContext(ctx, "unix", socket)
	if err != nil {
		return false
	}
	defer conn.Close()
	deadline, _ := ctx.Deadline()
	if err := conn.SetDeadline(deadline); err != nil {
		return false
	}
	peer, err := localPeerPID(conn)
	if err != nil || peer != pid {
		return false
	}
	if _, err := io.WriteString(conn, "{\"op\":\"node.release.readiness\",\"timeout_ms\":500}\n"); err != nil {
		return false
	}
	var response localResponse
	return json.NewDecoder(io.LimitReader(conn, 1024)).Decode(&response) == nil &&
		!response.OK && response.Code == ExitUsage && response.Error == localUnknownOperation
}

func releaseProcessGeneration(ctx context.Context, service releaseManagedService, process releaseServiceProcess) (releaseServiceProcess, error) {
	if process.PID <= 0 || process.Generation != "" {
		return process, nil
	}
	out, err := service.run(ctx, "/bin/ps", "-p", strconv.Itoa(process.PID), "-o", "lstart=")
	process.Generation = strings.TrimSpace(string(out))
	if err != nil || process.Generation == "" {
		return process, errors.New("process start identity unavailable")
	}
	return process, nil
}

func runningReleaseExecutable(ctx context.Context, path string) (bool, error) {
	expected, err := os.Lstat(path)
	if err != nil {
		return false, err
	}
	if !expected.Mode().IsRegular() || expected.Mode().Perm()&0100 == 0 {
		return false, nil
	}
	switch runtime.GOOS {
	case "linux":
		actual, err := os.Stat("/proc/self/exe")
		return err == nil && os.SameFile(expected, actual), err
	case "darwin":
		return darwinReleaseExecutableMatches(ctx, expected)
	default:
		return false, errors.New("running executable identity unavailable on this platform")
	}
}

func darwinReleaseExecutableMatches(ctx context.Context, expected os.FileInfo) (bool, error) {
	image, err := os.Executable()
	if err != nil {
		return false, err
	}
	canonical, err := darwinReleaseVnodePath(image)
	if err != nil || canonical == "" {
		canonical, _ = filepath.EvalSymlinks(image)
	}
	ctx, cancel := context.WithTimeout(ctx, releaseObserveLimit)
	defer cancel()
	out, err := runReleaseManager(ctx, "/usr/sbin/lsof", "-nP", "-a", "-p", strconv.Itoa(os.Getpid()), "-d", "txt", "-F", "fDin")
	if err != nil {
		return false, err
	}
	stat, ok := expected.Sys().(*syscall.Stat_t)
	if !ok {
		return false, errors.New("selected executable identity unavailable")
	}
	// Use the launch path only to locate the main text record. Its
	// device and inode come from the mapped vnode, not from the path.
	imageName := releaseLsofTextName(image)
	var canonicalName string
	if canonical != "" {
		canonicalName = releaseLsofTextName(canonical)
	}
	var device, inode string
	var observed, matches bool
	for line := range strings.SplitSeq(string(out), "\n") {
		switch {
		case strings.HasPrefix(line, "f"):
			device, inode = "", ""
		case strings.HasPrefix(line, "D"):
			device = strings.TrimPrefix(line, "D")
		case strings.HasPrefix(line, "i"):
			inode = strings.TrimPrefix(line, "i")
		case line == imageName || canonicalName != "" && line == canonicalName:
			dev, devErr := strconv.ParseUint(device, 0, 32)
			ino, inoErr := strconv.ParseUint(inode, 10, 64)
			if observed || devErr != nil || inoErr != nil {
				return false, errors.New("ambiguous running executable identity")
			}
			observed = true
			matches = dev == uint64(uint32(stat.Dev)) && ino == stat.Ino
		}
	}
	if !observed {
		return false, errors.New("running executable identity unavailable")
	}
	return matches, nil
}

// lsof renders name fields in the C locale forced by runReleaseManager.
func releaseLsofTextName(path string) string {
	const digits = "0123456789abcdef"
	var field strings.Builder
	field.Grow(len(path) + 1)
	field.WriteByte('n')
	for _, c := range []byte(path) {
		switch c {
		case '\\':
			field.WriteString("\\\\")
		case '\b':
			field.WriteString("\\b")
		case '\t':
			field.WriteString("\\t")
		case '\n':
			field.WriteString("\\n")
		case '\f':
			field.WriteString("\\f")
		case '\r':
			field.WriteString("\\r")
		default:
			switch {
			case c < ' ':
				field.WriteByte('^')
				field.WriteByte(c + '@')
			case c >= 0x7f:
				field.WriteString("\\x")
				field.WriteByte(digits[c>>4])
				field.WriteByte(digits[c&0xf])
			default:
				field.WriteByte(c)
			}
		}
	}
	return field.String()
}

// A false result with no error requires a successful identity observation.
func releaseProcessMatches(ctx context.Context, service releaseManagedService, pid int, path string) (bool, error) {
	expected, err := os.Stat(path)
	if err != nil {
		return false, err
	}
	if runtime.GOOS == "linux" {
		process, err := os.Stat(filepath.Join("/proc", strconv.Itoa(pid), "exe"))
		return err == nil && os.SameFile(expected, process), err
	}
	out, err := service.run(ctx, "/usr/sbin/lsof", "-a", "-p", strconv.Itoa(pid), "-d", "txt", "-Fn")
	if err != nil {
		return false, err
	}
	var observed bool
	var statErr error
	for line := range strings.SplitSeq(string(out), "\n") {
		if candidate, ok := strings.CutPrefix(line, "n"); ok {
			actual, err := os.Stat(candidate)
			if err != nil {
				statErr = err
				continue
			}
			if os.SameFile(expected, actual) {
				return true, nil
			}
			observed = true
		}
	}
	if statErr != nil {
		return false, statErr
	}
	if !observed {
		return false, errors.New("running executable identity unavailable")
	}
	return false, nil
}
