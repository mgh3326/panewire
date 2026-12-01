package zombies

import (
	"os"
	"os/exec"
	"testing"
	"time"
)

func TestChildrenCountsAnUnwaitedExitedChild(t *testing.T) {
	self := os.Getpid()
	base, err := Children(self)
	if err != nil {
		t.Fatal(err)
	}
	cmd := exec.Command("sh", "-c", "exit 0")
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	waited := false
	t.Cleanup(func() {
		if !waited {
			_ = cmd.Wait()
		}
	})
	deadline := time.Now().Add(10 * time.Second)
	for {
		n, err := Children(self)
		if err != nil {
			t.Fatal(err)
		}
		if n == base+1 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("zombie children = %d, want %d while the child is unwaited", n, base+1)
		}
		time.Sleep(5 * time.Millisecond)
	}
	_ = cmd.Wait()
	waited = true
	if n, err := Children(self); err != nil || n != base {
		t.Fatalf("zombie children after Wait = %d, %v; want %d", n, err, base)
	}
}

func TestCountPSIgnoresLiveAndOtherParents(t *testing.T) {
	out := []byte("Ss   1\nZ    42\nZ+   42\nS    42\nZ    7\n\nbad\n")
	if got := countPS(out, 42); got != 2 {
		t.Fatalf("countPS = %d, want 2", got)
	}
}
