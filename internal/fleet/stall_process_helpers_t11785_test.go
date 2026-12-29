package fleet

import (
	"context"
	"os"
	"os/exec"
	"strings"
	"testing"
	"time"
)

func TestStallStartReadIsBoundedAndInUTC(t *testing.T) {
	a := testApp(t)
	runner := &fakeRunner{Do: func(c Command) Result {
		if c.Name == "ps" {
			return Result{Out: "  100 Wed Dec 31 10:00:00 2025\n  200 Wed Dec 31 10:00:05 2025\n"}
		}
		return Result{Out: `{"process_info":{"shell_pid":1,"foreground_processes":[{"pid":100,"argv0":"claude"},{"pid":200,"argv0":"python3.13"}]}}`}
	}}
	a.Runner = runner
	commands, err := a.StallForegroundCommands(context.Background(), "w:p1", "claude")
	if err != nil || len(commands) != 0 {
		t.Fatalf("commands=%+v err=%v; want none", commands, err)
	}
	var reads []Command
	for _, c := range runner.Calls {
		if c.Name == "ps" {
			reads = append(reads, c)
		}
	}
	if len(reads) != 1 || reads[0].Timeout <= 0 || strings.Join(reads[0].Env, " ") != "LC_ALL=C TZ=UTC0" {
		t.Fatalf("start reads=%+v", reads)
	}
}

// A pid whose process started after the listing was taken is another process
// than the listed one, even when that start falls inside the helper window.
func TestStallForegroundReusedPIDIsNotAHelper(t *testing.T) {
	a := testApp(t) // its clock reads 2026-01-01 00:00:00 UTC
	a.Runner = &fakeRunner{Do: func(c Command) Result {
		if c.Name == "ps" {
			return Result{Out: "  100 Wed Dec 31 23:59:50 2025\n  200 Thu Jan  1 00:00:20 2026\n"}
		}
		return Result{Out: `{"process_info":{"shell_pid":1,"foreground_processes":[{"pid":100,"argv0":"claude"},{"pid":200,"argv0":"python3.13"}]}}`}
	}}
	commands, err := a.StallForegroundCommands(context.Background(), "w:p1", "claude")
	if err != nil || len(commands) != 1 || commands[0].PID != 200 || !commands[0].Started.IsZero() {
		t.Fatalf("commands=%+v err=%v; want the reused pid, unidentified", commands, err)
	}
}

func TestStallForegroundBadRowAfterCommandStaysBusy(t *testing.T) {
	a := testApp(t)
	a.Runner = &fakeRunner{Do: func(Command) Result {
		return Result{Out: `{"process_info":{"shell_pid":1,"foreground_processes":[{"pid":3,"argv0":"make"},{"pid":0}]}}`}
	}}
	if busy, err := a.StallForegroundBusy(context.Background(), "w:p1", "codex"); err != nil || !busy {
		t.Fatalf("busy=%v err=%v; want busy", busy, err)
	}
}

// The real ps of this host: a live process has a start near now, and one that
// has exited has none without spoiling the read.
func TestStallProcessStartsReadsTheOS(t *testing.T) {
	gone := exec.Command("true")
	if err := gone.Run(); err != nil {
		t.Fatal(err)
	}
	before := time.Now()
	child := exec.Command("sleep", "30")
	if err := child.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = child.Process.Kill()
		_ = child.Wait()
	})
	a := &App{Runner: ExecRunner{}}
	starts := a.processStarts(context.Background(), []int{os.Getpid(), child.Process.Pid, gone.Process.Pid})
	self, ok := starts[os.Getpid()]
	started, childOK := starts[child.Process.Pid]
	if !ok || !childOK {
		t.Fatalf("starts=%v; want this process and its child", starts)
	}
	if _, found := starts[gone.Process.Pid]; found {
		t.Fatalf("starts=%v; the exited process has one", starts)
	}
	if off := started.Sub(before).Abs(); off > 5*time.Second || started.Before(self.Add(-2*time.Second)) {
		t.Fatalf("child started %v, %v from now; this process %v", started, off, self)
	}
}
