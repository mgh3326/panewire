package panewire

import (
	"errors"
	"os"
	"path/filepath"
	"runtime"
	"slices"
)

const (
	nodeReleaseConfigEnv = "PANEWIRE_NODE_RELEASE_CONFIG"
	hubReleaseConfigEnv  = "PANEWIRE_HUB_RELEASE_CONFIG"
	releaseConfigLimit   = 32 << 10
	releaseMaxServices   = 8
)

type nodeReleaseEnrollment struct {
	Accept         bool                   `json:"accept"`
	Store          string                 `json:"store"`
	Origin         string                 `json:"origin"`
	Supervisor     string                 `json:"supervisor"`
	Snapshot       string                 `json:"snapshot"`
	CloseOpsProof  string                 `json:"close_ops_proof"`
	CompatibleTags []string               `json:"compatible_tags"`
	Services       []releaseServiceTarget `json:"services"`
}

func (c nodeReleaseEnrollment) valid() bool {
	if !validNodeCommandPath(c.Store) || filepath.Clean(c.Store) != c.Store || c.Store == "/" {
		return false
	}
	if !c.Accept {
		return true
	}
	if !validNodeCommandPath(c.Supervisor) || !validNodeCommandPath(c.Snapshot) ||
		!validNodeCommandPath(c.CloseOpsProof) || len(c.CompatibleTags) == 0 {
		return false
	}
	if _, err := releaseArtifactOriginURL(c.Origin, "v0.0.0", "SHA256SUMS"); err != nil {
		return false
	}
	return validReleaseServiceRoster(c.Services)
}

func validReleaseServiceRoster(services []releaseServiceTarget) bool {
	if len(services) == 0 || len(services) > releaseMaxServices {
		return false
	}
	for i, service := range services {
		if !service.valid() || service.Manager == releaseLaunchd && runtime.GOOS != "darwin" ||
			service.Manager == releaseSystemd && runtime.GOOS != "linux" ||
			!validNodeCommandPath(service.Jobs) || !validNodeCommandPath(service.Journal) || !validNodeCommandPath(service.Socket) {
			return false
		}
		if slices.ContainsFunc(services[:i], func(other releaseServiceTarget) bool {
			return other.Scope == service.Scope && other.Name == service.Name || other.Machine == service.Machine || other.Socket == service.Socket
		}) {
			return false
		}
	}
	return true
}

func loadNodeReleaseEnrollment() (nodeReleaseEnrollment, error) {
	var c nodeReleaseEnrollment
	found, err := loadReleaseConfig(os.Getenv(nodeReleaseConfigEnv), &c)
	if err == nil && found && !c.valid() {
		err = errors.New("invalid node release enrollment")
	}
	return c, err
}

type hubReleaseEnrollment struct {
	Issue     bool                        `json:"issue"`
	PermitDir string                      `json:"permit_dir"`
	Nodes     map[string]hubReleaseTarget `json:"nodes,omitempty"`
}

type hubReleaseTarget struct {
	Platform string   `json:"platform"`
	Machines []string `json:"machines"`
}

func loadHubReleaseEnrollment() (hubReleaseEnrollment, error) {
	var c hubReleaseEnrollment
	found, err := loadReleaseConfig(os.Getenv(hubReleaseConfigEnv), &c)
	if err == nil && found && !validNodeCommandPath(c.PermitDir) {
		err = errors.New("invalid hub release permit directory")
	}
	return c, err
}

func loadReleaseConfig(path string, target any) (bool, error) {
	if path == "" {
		return false, nil
	}
	if !validNodeCommandPath(path) {
		return false, errors.New("invalid release config path")
	}
	dir, err := os.OpenRoot(filepath.Dir(path))
	if err != nil {
		return false, err
	}
	defer dir.Close()
	found, err := readPrivateReleaseRecord(dir, filepath.Base(path), releaseConfigLimit, target)
	if !found && err == nil {
		err = errors.New("configured release enrollment is missing")
	}
	return found, err
}
