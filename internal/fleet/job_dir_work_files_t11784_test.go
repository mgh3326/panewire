package fleet

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"
)

// hk 11784 (operator decision 662): the gate's last condition keeps a finished
// job's dir that holds a git work copy or a work file. The numbers below are
// the brief's Acceptance list.

// confirmArtifacts writes each file under j1/evidence or j1/final and answers
// hk with a drive-confirmed record of each, so the artifact check passes them.
func (r *ttlRig) confirmArtifacts(files ...string) {
	r.t.Helper()
	r.hk.SetTask("42", hkTaskJSON(42, "merged", "t", "", "proj", "{}"))
	var keys []map[string]string
	for i, rel := range files {
		body := []byte("bytes of " + rel)
		r.write("j1", rel, body)
		rec := ArtifactRecord{Schema: "fleet.artifact.v2", Name: "run", Host: r.a.machine(), Job: "j1", Task: "42", Archive: Archive{Source: filepath.Join(r.dir("j1"), filepath.Dir(rel)), State: "drive_confirmed", Contents: []Content{{Path: filepath.Base(rel), Bytes: int64(len(body)), SHA: sha(body), Mirror: true}}}}
		raw, err := json.Marshal(rec)
		if err != nil {
			r.t.Fatal(err)
		}
		key := "artifacts/proj/42/j1/run" + string(rune('a'+i))
		r.hk.SetDoc(key, string(raw))
		keys = append(keys, map[string]string{"key": key})
	}
	listing, err := json.Marshal(map[string]any{"documents": keys})
	if err != nil {
		r.t.Fatal(err)
	}
	r.hk.Handle(func(req hkRequest) (int, string, bool) {
		return http.StatusOK, string(listing), req.Method == http.MethodGet && req.Path == "/v1/documents"
	})
	r.age("j1")
}

// Acceptance 1.
func TestJobDirWorkFilesKeep(t *testing.T) {
	places := map[string]struct {
		dir       string
		confirmed bool
	}{
		"at the root":              {},
		"in a subfolder":           {dir: "out/models/"},
		"under confirmed evidence": {dir: "evidence/", confirmed: true},
		"under confirmed final":    {dir: "final/", confirmed: true},
	}
	seed := func(t *testing.T, rel string, confirmed bool) *ttlRig {
		r := newTTLRig(t)
		r.seedJob("j1")
		if confirmed {
			r.confirmArtifacts(rel)
		} else {
			r.write("j1", rel, []byte("x"))
			r.age("j1")
		}
		return r
	}
	for place, at := range places {
		// The same dir with any other name is deleted, so the name is what keeps.
		t.Run("another name "+place, func(t *testing.T) {
			r := seed(t, at.dir+"run.log", at.confirmed)
			wantDelete(t, r, r.pass(true), "j1", "confirmed")
		})
		for _, ext := range []string{".fbx", ".blend", ".glb", ".zip", ".patch", ".diff"} {
			for _, name := range []string{"model" + ext, "MODEL" + strings.ToUpper(ext)} {
				t.Run(name+" "+place, func(t *testing.T) {
					r := seed(t, at.dir+name, at.confirmed)
					wantKeep(t, r, r.pass(true), "j1", "work-files")
					if !r.exists("j1") {
						t.Fatal("j1 was deleted")
					}
				})
			}
		}
	}
}

// Acceptance 2.
func TestJobDirWorkCopyKeeps(t *testing.T) {
	cases := map[string]string{
		"a .git directory at the root":        ".git/HEAD",
		"a .git file at the root":             ".git",
		"a .git directory three levels down":  "a/b/c/.git/HEAD",
		"a .git file three levels down":       "a/b/c/.git",
		"a .GIT directory, read without case": "a/.GIT/HEAD",
		"a .git directory under evidence":     "evidence/tree/.git/HEAD",
	}
	for name, rel := range cases {
		for _, patch := range []bool{false, true} {
			title := name
			if patch {
				title += " beside a patch"
			}
			t.Run(title, func(t *testing.T) {
				r := newTTLRig(t)
				r.seedJob("j1")
				if strings.HasPrefix(rel, "evidence/") {
					r.confirmArtifacts(rel)
				} else {
					r.write("j1", rel, []byte("ref\n"))
				}
				if patch {
					r.write("j1", "work.patch", []byte("diff\n"))
				}
				r.age("j1")
				wantKeep(t, r, r.pass(true), "j1", "work-copy")
				if !r.exists("j1") {
					t.Fatal("j1 was deleted")
				}
			})
		}
	}
}

// Acceptance 3.
func TestJobDirWorkFilesAbandonedWorktreePatch(t *testing.T) {
	const patch = "abandoned-worktree.patch"
	cases := []struct {
		name, id string
		files    []string
		reason   string // "" deletes
	}{
		{"alone in a mwr- dir", "mwr-x", []string{patch}, ""},
		{"one level down", "mwr-x", []string{"sub/" + patch}, "work-files"},
		{"another patch beside it", "mwr-x", []string{patch, "other.patch"}, "work-files"},
		{"in a dir not named mwr-", "j1", []string{patch}, "work-files"},
		{"in a dir with mwr- inside its name", "a-mwr-x", []string{patch}, "work-files"},
		{"another spelling", "mwr-x", []string{"abandoned-worktree.PATCH"}, "work-files"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			r := newTTLRig(t)
			r.seedJob(c.id)
			for _, file := range c.files {
				r.write(c.id, file, []byte("diff\n"))
			}
			r.age(c.id)
			out := r.pass(true)
			if c.reason == "" {
				wantDelete(t, r, out, c.id, "confirmed")
				return
			}
			wantKeep(t, r, out, c.id, c.reason)
		})
	}
}

// Acceptance 4: every place the gate decides.
func TestJobDirWorkFilesKeepInEveryPass(t *testing.T) {
	for reason, rel := range map[string]string{"work-files": "model.glb", "work-copy": "tree/.git/HEAD"} {
		seed := func(t *testing.T) *ttlRig {
			r := newTTLRig(t)
			r.seedJob("j1")
			r.write("j1", rel, []byte("x"))
			r.age("j1")
			return r
		}
		kept := func(t *testing.T, r *ttlRig) {
			t.Helper()
			if _, err := os.Stat(filepath.Join(r.dir("j1"), rel)); err != nil {
				t.Fatalf("the %s dir lost %s: %v", reason, rel, err)
			}
		}
		t.Run(reason+" in the node pass", func(t *testing.T) {
			r := seed(t)
			wantKeep(t, r, r.run(&JobDirTTL{TTL: DefaultJobDirTTL, Apply: true, ArchiveUnconfirmed: true, RelayOwed: relayOwes(false, nil)}), "j1", reason)
			kept(t, r)
		})
		t.Run(reason+" in the at-end pass", func(t *testing.T) {
			r := seed(t)
			if got := (&JobDirTTL{RelayOwed: relayOwes(false, nil)}).ExpireEnded(context.Background(), r.a, "j1"); got != reason {
				t.Fatalf("at-end reason = %q, want %s", got, reason)
			}
			kept(t, r)
		})
		t.Run(reason+" in the CLI and its dry run", func(t *testing.T) {
			r := seed(t)
			r.now = r.base.Add(73 * time.Hour)
			for _, args := range [][]string{{"--expire-job-dirs"}, {"--apply", "--expire-job-dirs"}} {
				var out bytes.Buffer
				r.a.Out = &out
				if err := r.a.hygiene(context.Background(), "reap", args); err != nil {
					t.Fatalf("reap %v: %v", args, err)
				}
				wantKeep(t, r, out.String(), "j1", reason)
				kept(t, r)
			}
		})
		t.Run(reason+" added between the scan and the re-check", func(t *testing.T) {
			r := newTTLRig(t)
			r.seedJob("j1")
			p := &JobDirTTL{TTL: DefaultJobDirTTL, Apply: true}
			// Moved in with its old times, so that too-young does not keep it.
			p.beforeRecheck = func(string) {
				r.write("j1", rel, []byte("x"))
				r.age("j1")
			}
			wantKeep(t, r, r.run(p), "j1", reason)
			kept(t, r)
		})
	}
}

// Acceptance 5: a symlink is not followed and does not count by its name.
func TestJobDirWorkFilesIgnoreSymlinks(t *testing.T) {
	outside := func(t *testing.T) string {
		dir := t.TempDir()
		for _, name := range []string{"model.fbx", ".git/HEAD"} {
			path := filepath.Join(dir, name)
			if err := os.MkdirAll(filepath.Dir(path), 0700); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(path, []byte("x"), 0600); err != nil {
				t.Fatal(err)
			}
		}
		return dir
	}
	for name, link := range map[string]struct{ at, to string }{
		"x.fbx":                  {"x.fbx", "model.fbx"},
		".git":                   {".git", ".git"},
		"a dir that holds both":  {"linked", "."},
		"a dangling model patch": {"gone.patch", "gone"},
	} {
		t.Run(name, func(t *testing.T) {
			r := newTTLRig(t)
			r.seedJob("j1")
			target := outside(t)
			if err := os.Symlink(filepath.Join(target, link.to), filepath.Join(r.dir("j1"), link.at)); err != nil {
				t.Fatal(err)
			}
			// age cannot reach a symlink's own mtime (the wall clock's).
			r.now = time.Now().Add(73 * time.Hour)
			wantDelete(t, r, r.pass(true), "j1", "confirmed")
			if _, err := os.Stat(filepath.Join(target, "model.fbx")); err != nil {
				t.Fatalf("the link's target was touched: %v", err)
			}
		})
	}
}

// Acceptance 5: a dir an earlier condition keeps shows that reason, and the
// node still uploads its report.
func TestJobDirWorkFilesComeAfterTheReports(t *testing.T) {
	r := newTTLRig(t)
	r.seedJob("j1")
	body := []byte("a round hk does not hold\n")
	r.write("j1", "report-r1.md", body)
	r.write("j1", "model.blend", []byte("x"))
	r.age("j1")
	wantKeep(t, r, r.pass(false), "j1", "report-unconfirmed")
	wantKeep(t, r, r.pass(true), "j1", "report-unconfirmed")
	wantKeep(t, r, r.run(archivePass()), "j1", "work-files")
	r.wantStored(reportDocumentKey("j1", sha(body)), body)
}

// Acceptance 6.
func TestJobDirDisposeWorkFiles(t *testing.T) {
	seed := func(t *testing.T, rel string) *ttlRig {
		r := newTTLRig(t)
		r.seedJob("j1")
		r.write("j1", rel, []byte("x"))
		r.age("j1")
		return r
	}
	otherLane := []string{"--lane", "other", "--job", "j1", "--note", disposeNote}
	t.Run("the owning lane disposes of a work-files folder", func(t *testing.T) {
		r := seed(t, "out/model.zip")
		out, id := r.planOf("j1")
		if !strings.Contains(out, "job=j1 action=dispose waived=work-files ") {
			t.Fatalf("plan:\n%s", out)
		}
		if out, code := r.apply(id, "j1"); code != 0 || r.exists("j1") {
			t.Fatalf("apply exit=%d:\n%s", code, out)
		}
		if got := r.record(id).Rows[0]; got.Outcome != "deleted" || !slices.Equal(got.Waived, []string{"work-files"}) {
			t.Fatalf("record row = %+v", got)
		}
	})
	t.Run("another lane is refused a work-files folder", func(t *testing.T) {
		wantOtherLaneRefused(t, seed(t, "model.zip"), otherLane, "owner-mismatch")
	})
	t.Run("a work-copy folder is refused as holds-git", func(t *testing.T) {
		for _, rel := range []string{".git", "tree/.git/HEAD"} {
			r := seed(t, rel)
			wantRefused(t, r, "j1", "holds-git")
			wantOtherLaneRefused(t, r, otherLane, "holds-git")
		}
	})
	t.Run("a work-copy folder that also holds work files", func(t *testing.T) {
		r := seed(t, "tree/.git/HEAD")
		r.write("j1", "work.patch", []byte("diff\n"))
		r.age("j1")
		wantRefused(t, r, "j1", "holds-git")
	})
	t.Run("a folder whose name is no job id", func(t *testing.T) {
		r := newTTLRig(t)
		r.write("j1 copy", "model.glb", []byte("x"))
		r.write("j2 copy", ".git", []byte("gitdir: /elsewhere\n"))
		r.age("j1 copy")
		r.age("j2 copy")
		out, _ := r.planOf("j1 copy", "--no-owner")
		if !strings.Contains(out, "waived=invalid-id,work-files ") {
			t.Fatalf("plan:\n%s", out)
		}
		wantRefused(t, r, "j2 copy", "holds-git", "--no-owner")
	})
	t.Run("a model that appears during the apply was not planned", func(t *testing.T) {
		r := newTTLRig(t)
		r.seedEvidence("j1", map[string]string{"run.log": "log\n"})
		_, id := r.planOf("j1")
		req, err := parseJobDirDispose(planArgs("j1", "--apply", "--plan", id))
		if err != nil {
			t.Fatal(err)
		}
		var out bytes.Buffer
		r.a.Out = &out
		d := &jobDirDisposer{a: r.a, req: req}
		d.gate.beforeRecheck = func(string) {
			r.write("j1", "model.fbx", []byte("x"))
			r.age("j1")
		}
		err = d.run(context.Background())
		if exitCodeOf(err) != exitStateConflict || !r.exists("j1") || !strings.Contains(out.String(), "job=j1 outcome=work-files\n") {
			t.Fatalf("error %v:\n%s", err, out.String())
		}
	})
}

func wantOtherLaneRefused(t *testing.T, r *ttlRig, args []string, reason string) {
	t.Helper()
	out, code := r.dispose(args...)
	if code != exitStateConflict || planLine.MatchString(out) || !strings.Contains(out, "reason="+reason) || !r.exists("j1") {
		t.Fatalf("plan exit=%d, want %s:\n%s", code, reason, out)
	}
}

// Acceptance 7.
func TestJobDirListingCountsWorkReasons(t *testing.T) {
	r := newTTLRig(t)
	r.seedJob("j1")
	r.seedJob("j2")
	r.write("j1", "model.fbx", []byte("x"))
	r.write("j2", ".git", []byte("gitdir: /elsewhere\n"))
	r.age("j1")
	r.age("j2")
	logs := captureSlog(t)
	listing, out := r.listingPass(true)
	for _, reason := range []string{"work-files", "work-copy"} {
		if got := listing.Reasons[reason].Count; got != 1 {
			t.Fatalf("listing counts %d %s:\n%s", got, reason, out)
		}
	}
	lines := logLines(logs, "job dir ttl pass")
	if len(lines) != 1 || !strings.Contains(lines[0], "keep_reasons=work-copy:1,work-files:1") {
		t.Fatalf("pass log = %q", lines)
	}
}
