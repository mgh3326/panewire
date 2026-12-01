package panewire

import (
	"context"
	"crypto/sha1"
	"crypto/sha256"
	"errors"
	"fmt"
	"hash"
	"io"
	"os"
	"os/exec"
	"strings"
)

// Compare the raw legacy files with the index. Git's status refresh invokes
// clean and process filters, which can write into the clone. Adoption's
// cleanliness check is advisory, so refuse content that needs conversion.
func artifactLegacyClean(ctx context.Context, dir, head string) (bool, error) {
	if _, err := artifactLegacyGit(ctx, dir, "diff-index", "--cached", "--quiet", "--no-ext-diff", "--no-textconv", head, "--"); err != nil {
		var exit *exec.ExitError
		if errors.As(err, &exit) && exit.ExitCode() == 1 {
			return false, nil
		}
		return false, err
	}
	untracked, err := artifactLegacyGit(ctx, dir, "ls-files", "--others", "--exclude-standard", "-z")
	if err != nil || untracked != "" {
		return false, err
	}
	index, err := artifactLegacyGit(ctx, dir, "ls-files", "--stage", "-z")
	if err != nil {
		return false, err
	}
	root, err := os.OpenRoot(dir)
	if err != nil {
		return false, err
	}
	defer root.Close()
	for entry := range strings.SplitSeq(index, "\x00") {
		if entry == "" {
			continue
		}
		if err := ctx.Err(); err != nil {
			return false, err
		}
		fields, name, ok := strings.Cut(entry, "\t")
		metadata := strings.Fields(fields)
		if !ok || len(metadata) != 3 || metadata[2] != "0" {
			return false, nil
		}
		if !artifactLegacyBlobMatches(root, name, metadata[0], metadata[1]) {
			return false, nil
		}
	}
	return true, nil
}

func artifactLegacyBlobMatches(root *os.Root, name, mode, expected string) bool {
	info, err := root.Lstat(name)
	if err != nil {
		return false
	}
	var digest hash.Hash
	switch len(expected) {
	case 40:
		digest = sha1.New()
	case 64:
		digest = sha256.New()
	default:
		return false
	}
	switch mode {
	case "100644", "100755":
		if !info.Mode().IsRegular() || (info.Mode()&0100 != 0) != (mode == "100755") {
			return false
		}
		file, err := root.Open(name)
		if err != nil {
			return false
		}
		defer file.Close()
		current, err := file.Stat()
		if err != nil || !os.SameFile(info, current) {
			return false
		}
		fmt.Fprintf(digest, "blob %d\x00", info.Size())
		if n, err := io.Copy(digest, file); err != nil || n != info.Size() {
			return false
		}
	case "120000":
		if info.Mode()&os.ModeSymlink == 0 {
			return false
		}
		target, err := root.Readlink(name)
		if err != nil {
			return false
		}
		fmt.Fprintf(digest, "blob %d\x00%s", len(target), target)
	default:
		return false
	}
	return fmt.Sprintf("%x", digest.Sum(nil)) == expected
}
