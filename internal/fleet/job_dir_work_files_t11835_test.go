package fleet

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestJobDirWorkFilesCleanWorktree(t *testing.T) {
	r := newTTLRig(t)
	r.seedOwnedJob("j1", "owner")
	r.store.records["j1"]["state"] = "completed"
	if err := saveAbandonedWorktree(r.dir("j1"), "j1", "tree", "ended", "", ""); err != nil {
		t.Fatal(err)
	}
	r.age("j1")
	r.toldPass(&JobDirTTL{})
	if r.exists("j1") || len(r.notices()) != 0 {
		t.Fatalf("clean job remains=%t, notices=%v", r.exists("j1"), r.notices())
	}
}

func TestJobDirWorkFilesPatchContents(t *testing.T) {
	const header = "# panewire abandoned worktree tree\n\n# status\n"
	const patch = AbandonedWorktreeFile
	full := header + "#" + strings.Repeat("x", 4096-len(header)-1)
	for _, tc := range []struct {
		name, rel, body string
	}{
		{"status", patch, header + " M file\n"},
		{"diff", patch, header + "diff --git a/file b/file"},
		{"another first line", patch, "# other\n" + header},
		{"4097 bytes", patch, full + "\n"},
		{"nested", "sub/" + patch, header},
		{"case", "abandoned-worktree.PATCH", header},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := newTTLRig(t)
			r.seedJob("j1")
			r.write("j1", tc.rel, []byte(tc.body))
			r.age("j1")
			wantKeep(t, r, r.pass(true), "j1", "work-files")
		})
	}

	t.Run("4096 bytes", func(t *testing.T) {
		r := newTTLRig(t)
		r.seedJob("j1")
		r.write("j1", patch, []byte(full))
		r.age("j1")
		wantDelete(t, r, r.pass(true), "j1", "confirmed")
	})

	seed := func(t *testing.T) *ttlRig {
		r := newTTLRig(t)
		r.seedJob("j1")
		r.write("j1", patch, []byte(header+"#diff\n"))
		r.age("j1")
		return r
	}
	t.Run("another patch beside it", func(t *testing.T) {
		r := seed(t)
		r.write("j1", "other.patch", []byte(header))
		r.age("j1")
		wantKeep(t, r, r.pass(true), "j1", "work-files")
	})
	t.Run("unreadable", func(t *testing.T) {
		if os.Geteuid() == 0 {
			t.Skip("root can read mode 000 files")
		}
		r := seed(t)
		if err := os.Chmod(filepath.Join(r.dir("j1"), patch), 0); err != nil {
			t.Fatal(err)
		}
		wantKeep(t, r, r.pass(true), "j1", "work-files")
	})
	t.Run("locked recheck", func(t *testing.T) {
		r := seed(t)
		p := &JobDirTTL{TTL: DefaultJobDirTTL, Apply: true}
		// Preserve size and mtime so only a fresh read sees the change.
		p.beforeRecheck = func(id string) {
			r.write(id, patch, []byte(header+"+diff\n"))
			r.age(id)
		}
		wantKeep(t, r, r.run(p), "j1", "work-files")
	})
	t.Run("before rename", func(t *testing.T) {
		r := seed(t)
		p := &JobDirTTL{TTL: DefaultJobDirTTL, Apply: true}
		diff := header + "+diff\n"
		p.beforeRename = func(id string) {
			r.write(id, patch, []byte(diff))
			r.age(id)
		}
		wantKeep(t, r, r.run(p), "j1", "changed-during-pass")
		got, err := os.ReadFile(filepath.Join(r.dir("j1"), patch))
		if err != nil || string(got) != diff {
			t.Fatalf("restored patch = %q, %v, want %q", got, err, diff)
		}
	})
}
