package panewire

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/mgh3326/panewire/internal/fleet"
	"golang.org/x/sys/unix"
)

const (
	nodeCommandJobNotesSave = "job.notes_save"
	hubCapabilityJobNotes   = "job_notes_v1"
	nodeJobNotesTimeout     = 12 * time.Second
	jobNotesMaxSaved        = 40
	jobNotesMaxBytes        = 256 << 10
	jobNoteMaxBytes         = 64 << 10
	jobNotesListBytes       = 2 << 10
)

var (
	jobNotesWalkTimeout = 5 * time.Second
	jobNotesMaxEntries  = 20_000
)

type nodeJobNotesArgs struct {
	Job  string `json:"job"`
	Task int64  `json:"task"`
}

type jobNoteFile struct {
	Path string `json:"path"`
	Size int64  `json:"size"`
}

type nodeJobNotesResult struct {
	Outcome   string        `json:"outcome"`
	Reason    string        `json:"reason,omitempty"`
	Key       string        `json:"key,omitempty"`
	Saved     int           `json:"saved"`
	Left      int           `json:"left"`
	LeftBytes int64         `json:"left_bytes"`
	Partial   bool          `json:"partial"`
	Largest   []jobNoteFile `json:"largest,omitempty"`
}

func validJobNotePath(path string) bool {
	if skipJobNote(path) || !validHandoverUntrackedPath(path) || !filepath.IsLocal(path) || filepath.Clean(path) != path {
		return false
	}
	for name := range strings.SplitSeq(path, "/") {
		if strings.HasPrefix(name, ".") || nodeCredentialName(name) {
			return false
		}
	}
	return true
}

// Check the wire shape before decoding into structs. encoding/json accepts
// case aliases and duplicate keys, and a missing or null size looks like zero.
func decodeJobNotesResult(raw json.RawMessage, result *nodeJobNotesResult) bool {
	var fields map[string]json.RawMessage
	if nodeCommandRepeatedField(raw) || json.Unmarshal(raw, &fields) != nil {
		return false
	}
	required := []string{"outcome", "saved", "left", "left_bytes", "partial"}
	for _, name := range []string{"key", "reason", "largest"} {
		if _, ok := fields[name]; ok {
			required = append(required, name)
		}
	}
	if !nodeCommandHasFields(raw, required) {
		return false
	}
	if list, ok := fields["largest"]; ok {
		var entries []json.RawMessage
		if json.Unmarshal(list, &entries) != nil || len(entries) > 10 {
			return false
		}
		for _, entry := range entries {
			if nodeCommandRepeatedField(entry) || !nodeCommandHasFields(entry, []string{"path", "size"}) {
				return false
			}
		}
	}
	return decodeNodeCommandStrict(raw, result) && validNodeJobNotesResult(*result)
}

func validNodeJobNotesResult(r nodeJobNotesResult) bool {
	if r.Left < 0 || r.Left > jobNotesMaxEntries || r.LeftBytes < 0 || r.Left == 0 && r.LeftBytes != 0 {
		return false
	}
	if len(r.Largest) > min(10, r.Left) || r.Saved < 0 || r.Saved > jobNotesMaxSaved || r.Saved+r.Left > jobNotesMaxEntries {
		return false
	}
	seen := make(map[string]bool, len(r.Largest))
	listed := 0
	remaining := r.LeftBytes
	for i, file := range r.Largest {
		if seen[file.Path] {
			return false
		}
		seen[file.Path] = true
		listed += len(file.Path)
		if !validJobNotePath(file.Path) || listed > jobNotesListBytes || file.Size < 0 || file.Size > remaining {
			return false
		}
		if i > 0 && file.Size > r.Largest[i-1].Size {
			return false
		}
		remaining -= file.Size
	}
	if len(r.Largest) == r.Left && remaining != 0 {
		return false
	}
	switch r.Outcome {
	case "saved":
		parts := strings.Split(r.Key, "/")
		return r.Saved > 0 && r.Reason == "" && nodeHKDocumentKey(r.Key) &&
			len(parts) == 4 && parts[0] == "handover-notes" && validNodeJobName(parts[1]) &&
			parts[2] == "sha256" && releaseDigestPattern.MatchString(parts[3])
	case "save_failed":
		return r.Key == "" && r.Saved == 0 && (r.Reason == "save_failed" || r.Reason == "secret_like_content")
	case "none":
		return r.Key == "" && r.Saved == 0 && r.Reason == ""
	case "not-a-job":
		return r.Key == "" && r.Saved == 0 && r.Reason == "" && r.Left == 0 && !r.Partial
	}
	return false
}

func jobNotePriority(path string) int {
	base := filepath.Base(path)
	switch {
	case base == "report.draft.md":
		return 0
	case strings.HasPrefix(base, "report") && strings.HasSuffix(base, ".md"):
		return 1
	case strings.HasSuffix(base, ".md"):
		return 2
	default:
		return 3
	}
}

func jobNoteEligible(path string) bool {
	if strings.Count(path, "/") > 2 || !validJobNotePath(path) {
		return false
	}
	switch filepath.Ext(path) {
	case ".md", ".txt", ".tsv", ".csv", ".json", ".sh", ".py":
		return true
	}
	return false
}

func skipJobNote(path string) bool {
	first, _, _ := strings.Cut(path, "/")
	if capture, _ := filepath.Match("spawn-failure-*.txt", first); capture {
		return true
	}
	switch first {
	case "events", fleet.CloseOpDir, "brief-delivered.md", "panewire-watch.log", fleet.PaneScreenFile, fleet.AbandonedWorktreeFile, "submission.json":
		return true
	}
	return strings.HasPrefix(filepath.Base(path), ".")
}

// Device and inode bind the second open to the inventory without exposing
// filesystem identity on the wire.
type jobNoteCandidate struct {
	jobNoteFile
	dev, ino uint64
}

// Inventory first so directory order cannot displace the draft. Only the
// chosen candidates need a second open, relative to the same pinned root.
type jobNotesWalk struct {
	entries    int
	partial    bool
	candidates []jobNoteCandidate
	left       []jobNoteFile
}

func (w *jobNotesWalk) scan(ctx context.Context, dir *os.File, prefix string) {
	for {
		if ctx.Err() != nil {
			w.partial = true
			return
		}
		names, err := dir.Readdirnames(128)
		if err == io.EOF {
			return
		}
		if err != nil {
			w.partial = true
			return
		}
		for _, base := range names {
			if ctx.Err() != nil || w.entries >= jobNotesMaxEntries {
				w.partial = true
				return
			}
			w.entries++
			path := prefix + base
			if skipJobNote(path) {
				continue
			}
			// Once a path is too long to list it cannot be saved either.
			// Descend with "/" (an invalid relative prefix) so descendants
			// still count without retaining or extending the original path.
			if !validHandoverUntrackedPath(path) {
				path = ""
			}
			var stat unix.Stat_t
			if unix.Fstatat(int(dir.Fd()), base, &stat, unix.AT_SYMLINK_NOFOLLOW) != nil {
				w.partial = true
				continue
			}
			kind := stat.Mode & unix.S_IFMT
			if kind == unix.S_IFDIR {
				if nodeCredentialName(base) {
					// The name counts, but the subtree cannot be inventoried.
					w.partial = true
					w.left = append(w.left, jobNoteFile{path, stat.Size})
					continue
				}
				// Use only the component as the descriptor label. A joined
				// diagnostic name would retain every ancestor on the stack.
				child, err := openNodeDirectoryAt(dir, base, base)
				if err != nil {
					w.partial = true
					continue
				}
				w.scan(ctx, child, path+"/")
				child.Close()
				continue
			}
			file := jobNoteFile{path, stat.Size}
			if path != "" && kind == unix.S_IFREG && stat.Nlink == 1 && file.Size <= jobNoteMaxBytes && jobNoteEligible(path) {
				w.candidates = append(w.candidates, jobNoteCandidate{file, uint64(stat.Dev), uint64(stat.Ino)})
			} else {
				w.left = append(w.left, file)
			}
		}
	}
}

func readJobNote(root *os.File, file jobNoteCandidate) ([]byte, bool) {
	parent, err := openNodeWorktreeDirectoryAt(root, ".")
	if err != nil {
		return nil, false
	}
	parent, err = nodeDescendCheckout(parent, filepath.Dir(file.Path))
	if err != nil {
		return nil, false
	}
	defer parent.Close()
	f, err := nodeLeftoversOpen(parent, filepath.Base(file.Path))
	if err != nil {
		return nil, false
	}
	defer f.Close()
	// A name that passed the inventory can now alias an excluded file.
	var stat unix.Stat_t
	if unix.Fstat(int(f.Fd()), &stat) != nil || stat.Mode&unix.S_IFMT != unix.S_IFREG ||
		stat.Nlink != 1 || stat.Size != file.Size || stat.Mode&0444 == 0 ||
		uint64(stat.Dev) != file.dev || uint64(stat.Ino) != file.ino {
		return nil, false
	}
	data, err := io.ReadAll(io.LimitReader(f, file.Size+1))
	return data, err == nil && int64(len(data)) == file.Size && utf8.Valid(data) && !bytes.Contains(data, []byte{0})
}

func (w *jobNotesWalk) document(ctx context.Context, root *os.File, args nodeJobNotesArgs) (string, string, []jobNoteFile) {
	slices.SortFunc(w.candidates, func(a, b jobNoteCandidate) int {
		if d := jobNotePriority(a.Path) - jobNotePriority(b.Path); d != 0 {
			return d
		}
		if d := strings.Count(a.Path, "/") - strings.Count(b.Path, "/"); d != 0 {
			return d
		}
		return strings.Compare(a.Path, b.Path)
	})
	var body bytes.Buffer
	var key string
	var chosen []jobNoteFile
	var size int64
	for _, file := range w.candidates {
		if ctx.Err() != nil {
			w.partial = true
			w.left = append(w.left, file.jobNoteFile)
			continue
		}
		if len(chosen) < jobNotesMaxSaved && size+file.Size <= jobNotesMaxBytes {
			if data, ok := readJobNote(root, file); ok {
				before := body.Len()
				fmt.Fprintf(&body, "--- file: %s (%d bytes) ---\n", file.Path, file.Size)
				body.Write(data)
				body.WriteByte('\n')
				// The encoded request includes headers, metadata and JSON escapes.
				candidate := "handover-notes/" + args.Job + "/sha256/" + digest(body.String())
				if !fleet.TaskEvidenceFits(candidate, args.Job, args.Task, body.String()) {
					body.Truncate(before)
					w.left = append(w.left, file.jobNoteFile)
					continue
				}
				key = candidate
				chosen = append(chosen, file.jobNoteFile)
				size += file.Size
				continue
			}
		}
		w.left = append(w.left, file.jobNoteFile)
	}
	return body.String(), key, chosen
}

func (r *nodeJobNotesResult) countLeft(files []jobNoteFile) {
	slices.SortFunc(files, func(a, b jobNoteFile) int {
		if a.Size != b.Size {
			return cmp.Compare(b.Size, a.Size)
		}
		return strings.Compare(a.Path, b.Path)
	})
	listed := 0
	for _, file := range files {
		r.Left++
		r.LeftBytes += file.Size
		if len(r.Largest) < 10 && listed+len(file.Path) <= jobNotesListBytes && validJobNotePath(file.Path) {
			r.Largest = append(r.Largest, file)
			listed += len(file.Path)
		}
	}
}

func (client *HubClient) storeJobNotes(ctx context.Context, args nodeJobNotesArgs, key, body string) error {
	if !nodeHKDocumentKey(key) {
		return os.ErrInvalid
	}
	env, err := client.nodeHandoffkeepEnv()
	if err != nil {
		return err
	}
	evidence, err := fleet.NewTaskEvidence(env.URL, env.Token, env.CFID, env.CFSecret)
	if err != nil {
		return err
	}
	return evidence.StoreTaskEvidence(ctx, key, args.Job, args.Task, body)
}

func (client *HubClient) nodeJobNotesSave(ctx context.Context, args nodeJobNotesArgs) nodeJobNotesResult {
	root, _, found, err := client.openNodeJobDir(args.Job)
	if err != nil {
		return nodeJobNotesResult{Outcome: "save_failed", Reason: nodeHKSaveErrorReason(err), Partial: true}
	}
	if !found {
		return nodeJobNotesResult{Outcome: "not-a-job"}
	}
	defer root.Close()
	dir, err := root.Open(".")
	if err != nil {
		return nodeJobNotesResult{Outcome: "save_failed", Reason: nodeHKSaveErrorReason(err), Partial: true}
	}
	defer dir.Close()
	walkCtx, cancel := context.WithTimeout(ctx, jobNotesWalkTimeout)
	var walk jobNotesWalk
	walk.scan(walkCtx, dir, "")
	cancel()
	body, key, chosen := walk.document(ctx, dir, args)
	result := nodeJobNotesResult{Outcome: "none", Partial: walk.partial}
	if len(chosen) > 0 {
		if err := client.storeJobNotes(ctx, args, key, body); err != nil || ctx.Err() != nil {
			result.Outcome, result.Reason = "save_failed", nodeHKSaveErrorReason(err)
			walk.left = append(walk.left, chosen...)
		} else {
			result.Outcome, result.Key, result.Saved = "saved", key, len(chosen)
		}
	}
	result.countLeft(walk.left)
	return result
}
