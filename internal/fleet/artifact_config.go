package fleet

import (
	"io"
	"path/filepath"
	"regexp"
	"strings"
	"time"
)

type ArtifactInstall struct {
	Dir, Ref, PostInstall string
	Timeout               time.Duration
}

var artifactBranch = regexp.MustCompile(`^refs/heads/[A-Za-z0-9_][A-Za-z0-9_./-]*$`)

func artifactInstalls(value any) (map[string]ArtifactInstall, error) {
	if value == nil {
		return nil, nil
	}
	table, ok := value.(map[string]any)
	if !ok || len(table) > 16 {
		return nil, fail(exitConfig, "local.artifacts must be a table of at most 16 artifacts")
	}
	out := make(map[string]ArtifactInstall, len(table))
	for name, raw := range table {
		entry, ok := raw.(map[string]any)
		if !ok || !validID(name) {
			return nil, fail(exitConfig, "invalid local.artifacts entry")
		}
		spec := ArtifactInstall{Ref: "refs/heads/main", PostInstall: "sh install.sh", Timeout: 300 * time.Second}
		for key, value := range entry {
			switch key {
			case "dir", "ref", "post_install":
				s, ok := value.(string)
				if !ok || strings.TrimSpace(s) == "" || strings.ContainsRune(s, 0) {
					return nil, fail(exitConfig, "local.artifacts.%s.%s must be a nonempty string", name, key)
				}
				switch key {
				case "dir":
					spec.Dir = expand(s)
				case "ref":
					spec.Ref = s
				case "post_install":
					spec.PostInstall = s
				}
			case "timeout":
				n, ok := value.(int64)
				if !ok || n < 1 || n > 3600 {
					return nil, fail(exitConfig, "local.artifacts.%s.timeout must be an integer from 1 to 3600", name)
				}
				spec.Timeout = time.Duration(n) * time.Second
			default:
				return nil, fail(exitConfig, "unknown field in local.artifacts.%s", name)
			}
		}
		if !filepath.IsAbs(spec.Dir) || !artifactBranch.MatchString(spec.Ref) || strings.Contains(spec.Ref, "..") {
			return nil, fail(exitConfig, "local.artifacts.%s requires an absolute dir and a branch ref", name)
		}
		out[name] = spec
	}
	return out, nil
}

func validateArtifactHolds(table map[string]any) error {
	for name, raw := range table {
		entry, ok := raw.(map[string]any)
		if !ok {
			continue // Existing archive settings share [artifacts].
		}
		_, ok = entry["hold"].(bool)
		if !validID(name) || !ok || len(entry) != 1 {
			return fail(exitConfig, "artifacts.%s requires a boolean hold", name)
		}
	}
	return nil
}

func LocalArtifactInstalls() map[string]ArtifactInstall {
	cfg, err := LoadConfig(configPath(io.Discard))
	if err != nil {
		return nil
	}
	specs, _ := artifactInstalls(cfg.Local["artifacts"])
	return specs
}

func ArtifactInstallHolds() (map[string]bool, error) {
	cfg, err := LoadConfig(configPath(io.Discard))
	if err != nil {
		return nil, err
	}
	out := make(map[string]bool)
	for name, raw := range cfg.Artifacts {
		if entry, ok := raw.(map[string]any); ok {
			out[name], _ = entry["hold"].(bool)
		}
	}
	return out, nil
}
