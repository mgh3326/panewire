package panewire

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"regexp"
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
	return nodeSnapshotSaveTimeout
}

const (
	nodeSnapshotSaveTimeout = 20 * time.Second
	// The checks come first and the save may take all of its own time after
	// them, so a removal with snapshot gets both.
	nodeSnapshotRunTimeout = nodeCommandRunTimeout + nodeSnapshotSaveTimeout
)

// nodeDeadline bounds a node command, or a part of one, by budget.
func (c *HubClient) nodeDeadline(ctx context.Context, budget time.Duration) (context.Context, context.CancelFunc) {
	if c.nodeTimeout != nil {
		return c.nodeTimeout(ctx, budget)
	}
	return context.WithTimeout(ctx, budget)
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
	// hk's rule for MP3: net/http takes any file that starts with "ID3" for one
	// and knows none without that tag.
	if mime == "audio/mpeg" && !nodeID3Header(data) {
		mime = "application/octet-stream"
	}
	if mime == "application/octet-stream" && nodeMP3Frames(data) {
		mime = "audio/mpeg"
	}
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

// nodeHKDocumentKey is hk's document key rule. A job name may hold two dots in
// a row, which a key may not.
func nodeHKDocumentKey(key string) bool {
	return nodeHKDocumentKeyPattern.MatchString(key) && !strings.HasPrefix(key, "/") && !strings.Contains(key, "..")
}

var nodeHKDocumentKeyPattern = regexp.MustCompile(`^[A-Za-z0-9._\-/]{1,512}$`)

// nodeID3Header reports whether data begins with an ID3v2 tag header: version 2
// to 4, revision 0, and a size of four 7-bit bytes.
func nodeID3Header(data []byte) bool {
	return len(data) >= 10 && string(data[:3]) == "ID3" && data[3] >= 2 && data[3] <= 4 && data[4] == 0 &&
		data[6]|data[7]|data[8]|data[9] < 0x80
}

// nodeMP3Frames reports whether data begins with two consecutive MPEG Layer III
// frames of one version and sample rate, the second exactly where the first
// says it ends.
func nodeMP3Frames(data []byte) bool {
	size, kind, ok := nodeMP3Frame(data)
	if !ok || size >= len(data) {
		return false
	}
	_, next, ok := nodeMP3Frame(data[size:])
	return ok && next == kind
}

// nodeMP3Frame reads a Layer III frame header: the frame's size in bytes and a
// value naming its version and sample rate. Free-format and reserved values are
// not accepted.
func nodeMP3Frame(data []byte) (size int, kind byte, ok bool) {
	if len(data) < 4 || data[0] != 0xff || data[1]&0xe0 != 0xe0 {
		return 0, 0, false
	}
	version, layer := data[1]>>3&3, data[1]>>1&3
	bitrate, rate, padding := int(data[2]>>4), int(data[2]>>2&3), int(data[2]>>1&1)
	if version == 1 || layer != 1 || bitrate == 0 || bitrate == 15 || rate == 3 {
		return 0, 0, false
	}
	// kbit/s and Hz of MPEG 1; MPEG 2 and 2.5 have their own bit rates and
	// half and a quarter of the sample rates.
	hz := [3]int{44100, 48000, 32000}[rate]
	kind = version<<2 | byte(rate)
	switch version {
	case 3: // MPEG 1
		return 144000*[15]int{0, 32, 40, 48, 56, 64, 80, 96, 112, 128, 160, 192, 224, 256, 320}[bitrate]/hz + padding, kind, true
	case 2: // MPEG 2
		hz /= 2
	default: // MPEG 2.5
		hz /= 4
	}
	return 72000*[15]int{0, 8, 16, 24, 32, 40, 48, 56, 64, 80, 96, 112, 128, 144, 160}[bitrate]/hz + padding, kind, true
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
	// The document holds no file content, so it and its key are known before
	// anything is sent.
	body, err := json.Marshal(doc)
	if err != nil {
		return failed(err, paths...)
	}
	key := "handover-untracked/" + snapshot.Job + "/sha256/" + digest(string(body))
	if !nodeHKDocumentKey(key) {
		return nil, "", nodeUnsaved("save_failed", paths...)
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
			"save_failed", "secret_like_content", "changed_after_save", "in_place":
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
