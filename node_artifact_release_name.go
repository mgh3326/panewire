package panewire

import (
	"fmt"
	"regexp"
	"slices"
	"strings"
)

// A published release tag is a canonical stable vMAJOR.MINOR.PATCH. The
// release workflow's publication check also admits a prerelease suffix and a
// manual run builds a v0.0.0-dryrun.N tag; this store is deliberately
// narrower: it stages stable releases only, as the ticket requires.
var releaseTagPattern = regexp.MustCompile(`^v(?:0|[1-9][0-9]*)\.(?:0|[1-9][0-9]*)\.(?:0|[1-9][0-9]*)$`)

// releaseAssetTargets is the closed target list scripts/build-release.sh
// builds (scripts/build-release.sh:26). Its order is the published order.
var releaseAssetTargets = []string{"darwin/amd64", "darwin/arm64", "linux/amd64", "linux/arm64"}

// ReleaseAssetName maps a canonical stable release tag and one published
// target pair to the release asset basename: panewire_<tag>_<os>_<arch>, the
// format scripts/build-release.sh publishes. Every other tag or platform is
// refused. The result is a lookup key for the tagged asset in a release
// manifest, never a path: source trust, manifest interpretation and
// verification belong to the staging step.
func ReleaseAssetName(tag, platform string) (string, error) {
	if tag == "" {
		return "", fmt.Errorf("release asset name: empty tag")
	}
	if !releaseTagPattern.MatchString(tag) {
		return "", fmt.Errorf("release asset name: tag %q is not a canonical stable release tag", tag)
	}
	if !slices.Contains(releaseAssetTargets, platform) {
		return "", fmt.Errorf("release asset name: platform %q is not a published target", platform)
	}
	osName, arch, _ := strings.Cut(platform, "/")
	return "panewire_" + tag + "_" + osName + "_" + arch, nil
}
