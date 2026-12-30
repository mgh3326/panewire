package panewire

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/mgh3326/handoffkeep/client"
	"github.com/mgh3326/panewire/internal/fleet"
	"golang.org/x/sys/unix"
)

func (c *HubClient) snapshotSaveBudget() time.Duration {
	if c.nodeSnapshotSaveTimeout > 0 {
		return c.nodeSnapshotSaveTimeout
	}
	return 20 * time.Second
}

const (
	nodeSnapshotMaxFiles = 64
	nodeSnapshotMaxBytes = 16 << 20
)

// The document and the bounded reply share the same recovery references.
type nodeSavedPath struct {
	Path       string `json:"path"`
	SHA256     string `json:"sha256"`
	Attachment string `json:"attachment"`
}

type nodeSavedFile struct {
	nodeSavedPath
	Size int64       `json:"size"`
	Mode os.FileMode `json:"mode"`
	body []byte
	mime string
}

type nodeSavedDocument struct {
	Version int             `json:"v"`
	Job     string          `json:"job"`
	Task    int64           `json:"task"`
	Commit  string          `json:"commit"`
	Files   []nodeSavedFile `json:"files"`
}

func nodeBoundUnsavedPaths(paths []string) []string {
	// JSON replaces invalid bytes with U+FFFD. Quote these paths and escape
	// literal leading quotes too, so a printable lookalike stays distinct.
	for i, name := range paths {
		if !utf8.ValidString(name) || strings.HasPrefix(name, `"`) {
			paths[i] = strconv.Quote(name)
		}
	}
	slices.Sort(paths)
	return slices.Compact(paths)
}

func nodeUnsaved(reason string, paths ...string) nodeWorktreeRemoveResult {
	paths = nodeBoundUnsavedPaths(paths)
	total := len(paths)
	result := nodeWorktreeRemoveResult{Outcome: nodeRemoveUntrackedUnsaved, Reason: reason, FilesTotal: &total}
	result.Files = nodeBoundRemovePaths(result, paths)
	return result
}

func nodeHKSaveErrorReason(err error) string {
	if err != nil && client.ErrorCode(err) == "secret_like_content" {
		return "secret_like_content"
	}
	return "save_failed"
}

func nodeCredentialName(base string) bool {
	name := strings.ToLower(base)
	switch name {
	case ".env", ".netrc", ".npmrc", ".pypirc", "credentials", "auth.json", "token", "secrets":
		return true
	}
	for _, prefix := range []string{".env.", "id_rsa", "id_ed25519", "id_ecdsa", "credentials.", "token.", "secrets."} {
		if strings.HasPrefix(name, prefix) {
			return true
		}
	}
	for _, suffix := range []string{".env", ".pem", ".key", ".p12", ".pfx", ".jks", ".keystore", ".token"} {
		if strings.HasSuffix(name, suffix) {
			return true
		}
	}
	return false
}

// Match hk's attachment sniff and name checks before sending any file.
func nodeSnapshotMIME(base string, data []byte) string {
	switch strings.ToLower(filepath.Ext(base)) {
	case ".dump", ".sql", ".tar", ".tgz", ".zip", ".gz":
		return ""
	}
	mime, _, _ := strings.Cut(http.DetectContentType(data), ";")
	switch mime {
	case "text/plain", "text/html", "application/json", "application/x-ndjson":
		if !bytes.Contains(data[:min(len(data), 8<<10)], []byte{0}) {
			return "text/plain"
		}
	case "image/png", "image/jpeg", "image/gif", "image/webp", "application/pdf", "audio/wave", "audio/mpeg":
		return mime
	}
	return ""
}

// Pin before Git enumerates local names. A later look must use this same
// directory even when the move has changed its name.
func pinNodeSnapshotCheckout(workRoot, dir string) (*os.File, error) {
	rel, err := filepath.Rel(workRoot, dir)
	if err != nil || !filepath.IsLocal(rel) {
		rel, err = filepath.Rel(fleet.ResolvedPath(workRoot), dir)
	}
	if err != nil || !filepath.IsLocal(rel) || rel == "." {
		return nil, os.ErrInvalid
	}
	root, err := os.OpenRoot(workRoot)
	if err != nil {
		return nil, err
	}
	defer root.Close()
	parent, err := root.Open(".")
	if err != nil {
		return nil, err
	}
	return nodeDescendCheckout(parent, rel)
}

// nodeDescendCheckout consumes parent and returns the open directory at rel.
func nodeDescendCheckout(parent *os.File, rel string) (*os.File, error) {
	for part := range strings.SplitSeq(rel, "/") {
		next, err := openNodeWorktreeDirectoryAt(parent, part)
		parent.Close()
		if err != nil {
			return nil, err
		}
		parent = next
	}
	return parent, nil
}

func nodeSnapshotCheckoutMatches(checkout *os.File, dir string) bool {
	pinned, err := checkout.Stat()
	if err != nil {
		return false
	}
	live, err := os.Lstat(dir)
	return err == nil && live.IsDir() && os.SameFile(pinned, live)
}

// nodePinnedScanContext exempts the node's own descriptor on checkout from a
// process scan; a nil checkout exempts nothing.
func nodePinnedScanContext(ctx context.Context, checkout *os.File) context.Context {
	if checkout == nil {
		return ctx
	}
	return context.WithValue(ctx, nodeWorktreePinKey{}, strconv.Itoa(int(checkout.Fd())))
}

// Descend from the pinned checkout descriptor without following links in
// any component. A FIFO substituted between the two stats cannot block us.
func nodeReadLocalFile(root *os.File, name string, remaining int64) (nodeSavedFile, string) {
	var file nodeSavedFile
	if strings.HasSuffix(name, "/") || !filepath.IsLocal(name) || filepath.Clean(name) != name {
		return file, "not_regular"
	}
	if !utf8.ValidString(name) {
		return file, "type_not_accepted"
	}
	parent, err := openNodeWorktreeDirectoryAt(root, ".")
	if err != nil {
		return file, "unreadable"
	}
	parent, err = nodeDescendCheckout(parent, filepath.Dir(name))
	if err != nil {
		return file, "unreadable"
	}
	defer parent.Close()
	base := filepath.Base(name)
	var stat unix.Stat_t
	if unix.Fstatat(int(parent.Fd()), base, &stat, unix.AT_SYMLINK_NOFOLLOW) != nil {
		return file, "unreadable"
	}
	if stat.Mode&unix.S_IFMT != unix.S_IFREG {
		return file, "not_regular"
	}
	fd, err := unix.Openat(int(parent.Fd()), base, unix.O_RDONLY|unix.O_CLOEXEC|unix.O_NOFOLLOW|unix.O_NONBLOCK, 0)
	if err != nil {
		return file, "unreadable"
	}
	f := os.NewFile(uintptr(fd), name)
	defer f.Close()
	info, err := f.Stat()
	if err != nil || info.Mode().Perm()&0444 == 0 {
		return file, "unreadable"
	}
	if !info.Mode().IsRegular() {
		return file, "not_regular"
	}
	if nodeCredentialName(base) {
		return file, "credential_name"
	}
	if info.Size() > remaining {
		return file, "too_large"
	}
	body, err := io.ReadAll(io.LimitReader(f, info.Size()+1))
	if err != nil || int64(len(body)) != info.Size() {
		return file, "unreadable"
	}
	mime := nodeSnapshotMIME(base, body)
	if mime == "" {
		return file, "type_not_accepted"
	}
	file = nodeSavedFile{nodeSavedPath: nodeSavedPath{Path: name, SHA256: releaseArtifactBodyDigest(body)},
		Mode: info.Mode().Perm(), Size: info.Size(), body: body, mime: mime}
	if file.Size > 0 {
		file.Attachment = file.SHA256
	}
	return file, ""
}

func (c *HubClient) nodeSaveLocalFiles(ctx context.Context, root *os.File, snapshot nodeRemoveSnapshot, paths []string) ([]nodeSavedFile, string, nodeWorktreeRemoveResult) {
	if len(paths) > nodeSnapshotMaxFiles {
		return nil, "", nodeUnsaved("too_many", paths...)
	}
	doc := nodeSavedDocument{Version: 1, Job: snapshot.Job, Task: snapshot.Task, Commit: snapshot.Commit}
	remaining := int64(nodeSnapshotMaxBytes)
	for _, name := range paths {
		if ctx.Err() != nil {
			return nil, "", nodeUnsaved("save_failed", paths...)
		}
		file, reason := nodeReadLocalFile(root, name, remaining)
		if reason != "" {
			return nil, "", nodeUnsaved(reason, name)
		}
		remaining -= file.Size
		doc.Files = append(doc.Files, file)
	}
	failed := func(err error, names ...string) ([]nodeSavedFile, string, nodeWorktreeRemoveResult) {
		return nil, "", nodeUnsaved(nodeHKSaveErrorReason(err), names...)
	}
	if !nodeSnapshotCheckoutMatches(root, root.Name()) {
		return nil, "", nodeWorktreeRemoveResult{Outcome: nodeRemoveWorktreeChanged}
	}
	env, err := c.nodeHandoffkeepEnv()
	if err != nil {
		return failed(err, paths...)
	}
	evidence, err := fleet.NewTaskEvidence(env.URL, env.Token, env.CFID, env.CFSecret)
	if err != nil {
		return failed(err, paths...)
	}
	for i, file := range doc.Files {
		if file.Size != 0 {
			if err := evidence.PutTaskAttachment(ctx, snapshot.Task, filepath.Base(file.Path), file.mime, file.body, file.SHA256); err != nil {
				return failed(err, file.Path)
			}
			doc.Files[i].body = nil
		}
	}
	for _, file := range doc.Files {
		if file.Size != 0 {
			if err := evidence.VerifyAttachment(ctx, file.Attachment, file.Size); err != nil {
				return failed(err, file.Path)
			}
		}
	}
	body, err := json.Marshal(doc)
	if err != nil {
		return failed(err, paths...)
	}
	key := "handover-untracked/" + snapshot.Job + "/sha256/" + digest(string(body))
	if err := evidence.StoreTaskEvidence(ctx, key, snapshot.Job, snapshot.Task, string(body)); err != nil || ctx.Err() != nil {
		return failed(err, paths...)
	}
	return doc.Files, key, nodeWorktreeRemoveResult{}
}

// Compare both sets, including a saved path which has disappeared entirely.
func nodeCheckSaved(dir string, paths []string, first nodeWorktreeCleanliness) nodeWorktreeRemoveResult {
	saved := first.saved
	if len(paths) == 0 && len(saved) == 0 {
		return nodeWorktreeRemoveResult{}
	}
	root := first.checkout
	if !nodeSnapshotCheckoutMatches(root, dir) {
		return nodeWorktreeRemoveResult{Outcome: nodeRemoveWorktreeChanged}
	}
	var changed []string
	for _, name := range paths {
		i, ok := slices.BinarySearchFunc(saved, name, func(file nodeSavedFile, name string) int {
			return strings.Compare(file.Path, name)
		})
		if !ok {
			changed = append(changed, name)
			continue
		}
		current, reason := nodeReadLocalFile(root, name, saved[i].Size)
		if reason != "" || current.nodeSavedPath != saved[i].nodeSavedPath || current.Mode != saved[i].Mode {
			changed = append(changed, name)
		}
	}
	for _, file := range saved {
		if _, ok := slices.BinarySearch(paths, file.Path); !ok {
			changed = append(changed, file.Path)
		}
	}
	if len(changed) > 0 {
		return nodeUnsaved("changed_after_save", changed...)
	}
	return nodeWorktreeRemoveResult{}
}

func (result *nodeWorktreeRemoveResult) reportSaved(files []nodeSavedFile, key string) {
	result.SavedDocument = key
	result.SavedTotal = len(files)
	encoded, _ := json.Marshal(result)
	size := len(encoded) + len(`,"saved":[]`)
	for i, file := range files {
		entry, _ := json.Marshal(file.nodeSavedPath)
		size += len(entry) + 1
		if i == nodeWorktreeRemovePathsMax || size > nodeCommandMaxResultBytes {
			break
		}
		result.Saved = append(result.Saved, file.nodeSavedPath)
	}
}

func validNodeSnapshotSave(result nodeWorktreeRemoveResult) bool {
	if result.Outcome == nodeRemoveUntrackedUnsaved {
		switch result.Reason {
		case "not_regular", "unreadable", "too_many", "too_large", "credential_name", "type_not_accepted",
			"save_failed", "secret_like_content", "changed_after_save":
		default:
			return false
		}
		if len(result.Files) == 0 || !slices.IsSorted(result.Files) {
			return false
		}
		for i, path := range result.Files {
			if path == "" || i > 0 && path == result.Files[i-1] {
				return false
			}
		}
		if result.FilesTotal == nil || *result.FilesTotal < len(result.Files) {
			return false
		}
	} else if result.Reason != "" && result.Outcome != nodeRemoveLeftoversUnsaved {
		return false
	}
	if result.Saved == nil {
		return result.SavedTotal == 0 && result.SavedDocument == ""
	}
	if result.Outcome != nodeRemoveRemoved || result.Snapshot == "" || len(result.Saved) == 0 || result.Disposable != nil ||
		result.SavedTotal < len(result.Saved) || result.SavedTotal > nodeSnapshotMaxFiles {
		return false
	}
	key := strings.Split(result.SavedDocument, "/")
	if len(key) != 4 || key[0] != "handover-untracked" || !validNodeJobName(key[1]) || key[2] != "sha256" || !releaseDigestPattern.MatchString(key[3]) {
		return false
	}
	previous := ""
	for _, entry := range result.Saved {
		if entry.Path <= previous || !filepath.IsLocal(entry.Path) || filepath.Clean(entry.Path) != entry.Path ||
			!releaseDigestPattern.MatchString(entry.SHA256) || nodeCredentialName(filepath.Base(entry.Path)) ||
			(entry.Attachment == "") != (entry.SHA256 == digest("")) || entry.Attachment != "" && entry.Attachment != entry.SHA256 {
			return false
		}
		previous = entry.Path
	}
	return true
}
