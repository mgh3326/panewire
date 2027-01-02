package panewire

import (
	"bufio"
	"io"
	"log/slog"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"golang.org/x/sys/unix"
)

// daemonWatchdogTestDaemonEnv turns a run of the test binary into a daemon
// side: it starts a real watchdog child, names it on stdout and stops the
// watchdog once its stdin closes.
const daemonWatchdogTestDaemonEnv = "PANEWIRE_WATCHDOG_TEST_DAEMON"

func daemonWatchdogTestProcess(args []string) (int, bool) {
	if len(args) > 1 && args[1] == daemonWatchdogCommand {
		return Main(args[1:]), true
	}
	dir := os.Getenv(daemonWatchdogTestDaemonEnv)
	if dir == "" {
		return 0, false
	}
	deps := newDaemonWatchdogDeps(slog.Default())
	deps.launch = func(dir string) (daemonWatchdogChild, error) {
		child, err := launchDaemonWatchdogChild(dir)
		if err == nil {
			_, _ = io.WriteString(os.Stdout, strconv.Itoa(child.pid)+"\n")
		}
		return child, err
	}
	stop := superviseDaemonWatchdog(dir, deps)
	_, _ = io.Copy(io.Discard, os.Stdin)
	stop()
	return 0, true
}

// TestDaemonWatchdogChildEndsWithTheDaemonSide holds the daemon side's stderr,
// which the child inherits: it reads end of file only once both are gone. The
// child's tick is 30 s, so within the few seconds waited here only the end of
// file on the heartbeat pipe ends it.
func TestDaemonWatchdogChildEndsWithTheDaemonSide(t *testing.T) {
	for _, end := range []string{"ends normally", "is killed"} {
		t.Run(end, func(t *testing.T) {
			stderrRead, stderrWrite, err := os.Pipe()
			if err != nil {
				t.Fatal(err)
			}
			defer stderrRead.Close()
			daemon := exec.Command(os.Args[0])
			daemon.Env = []string{daemonWatchdogTestDaemonEnv + "=" + t.TempDir()}
			daemon.Stderr = stderrWrite
			stdin, err := daemon.StdinPipe()
			if err != nil {
				t.Fatal(err)
			}
			stdout, err := daemon.StdoutPipe()
			if err != nil {
				t.Fatal(err)
			}
			err = daemon.Start()
			_ = stderrWrite.Close()
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = daemon.Process.Kill() })
			line, err := bufio.NewReader(stdout).ReadString('\n')
			if err != nil {
				t.Fatalf("daemon side named no child: %v", err)
			}
			child, err := strconv.Atoi(strings.TrimSpace(line))
			if err != nil {
				t.Fatalf("child pid %q: %v", line, err)
			}
			said := make(chan string, 1)
			go func() {
				raw, _ := io.ReadAll(stderrRead)
				said <- string(raw)
			}()
			// Fixture pacing: let the child reach its read, so it is not
			// ended by the parent check of its own start.
			time.Sleep(500 * time.Millisecond)
			if !crashProcessAlive(child) {
				t.Fatalf("child %d is not running before the daemon side ends", child)
			}

			if end == "is killed" {
				if err := daemon.Process.Kill(); err != nil {
					t.Fatal(err)
				}
			} else if err := stdin.Close(); err != nil {
				t.Fatal(err)
			}
			err = daemon.Wait()
			if end == "ends normally" && err != nil {
				t.Fatalf("daemon side: %v", err)
			}
			select {
			case output := <-said:
				if strings.Contains(output, "daemon watchdog") {
					t.Fatalf("watchdog logged on a normal end: %s", output)
				}
			case <-time.After(5 * time.Second):
				_ = syscall.Kill(child, syscall.SIGKILL)
				t.Fatalf("child %d still runs 5 s after the daemon side ended", child)
			}
		})
	}
}

// A process the daemon starts later must not hold the write end: the child
// would never read end of file.
func TestDaemonWatchdogPipeIsNotInheritedByLaterProcesses(t *testing.T) {
	child, err := launchDaemonWatchdogChild(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	ended := make(chan error, 1)
	go func() { ended <- child.wait() }()
	t.Cleanup(func() { _ = child.pipe.Close() })

	raw, err := child.pipe.SyscallConn()
	if err != nil {
		t.Fatal(err)
	}
	var flags int
	var flagErr error
	if err := raw.Control(func(fd uintptr) { flags, flagErr = unix.FcntlInt(fd, unix.F_GETFD, 0) }); err != nil || flagErr != nil {
		t.Fatal(err, flagErr)
	}
	if flags&unix.FD_CLOEXEC == 0 {
		t.Fatal("the write end is not close-on-exec")
	}

	later := exec.Command("sleep", "60")
	if err := later.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = later.Process.Kill()
		_ = later.Wait()
	})
	// Fixture pacing: the child is reading, and nothing ends it by itself.
	time.Sleep(200 * time.Millisecond)
	select {
	case err := <-ended:
		t.Fatalf("child ended while the write end was open: %v", err)
	default:
	}
	if err := child.pipe.Close(); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-ended:
		if err != nil {
			t.Fatalf("child: %v", err)
		}
	case <-time.After(5 * time.Second):
		_ = syscall.Kill(child.pid, syscall.SIGKILL)
		t.Fatal("child still reads: a later process holds the write end")
	}
	if !crashProcessAlive(later.Process.Pid) {
		t.Fatal("the later process ended too early to prove anything")
	}
}
