package panewire

import (
	"slices"
	"strings"
)

const (
	nodeCommandReleaseOrder = "node.release.order"
	nodeReleaseCapability   = "node_release_v1"
	// nodeReleaseArmCapability is advertised only by a build whose supervisor
	// can arm an activation. The hub sends GRANT to no other node, so a build
	// that only stages and settles is never armed.
	nodeReleaseArmCapability = "node_release_arm_v1"
)

// NodeReleaseOrder binds a grant to one platform asset and one attempt on
// the authenticated machine. The trusted origin and service profile are local.
type NodeReleaseOrder struct {
	Machine    string `json:"machine"`
	Release    string `json:"release"`
	Platform   string `json:"platform"`
	Digest     string `json:"digest"`
	Generation uint64 `json:"generation"`
	Attempt    string `json:"attempt"`
}

func (o NodeReleaseOrder) valid() bool {
	return machineIDPattern.MatchString(o.Machine) &&
		len(o.Release) <= releaseStampMaxBytes && releaseTagPattern.MatchString(o.Release) &&
		slices.Contains(releaseAssetTargets, o.Platform) &&
		releaseDigestPattern.MatchString(o.Digest) &&
		o.Generation != 0 && validHubRequestID(o.Attempt)
}

// Each component of a canonical release tag is a decimal integer without
// leading zeros. Length and lexicographic order compare it without overflow.
func compareNodeReleaseTags(left, right string) int {
	l, r := strings.Split(left, "."), strings.Split(right, ".")
	for i := range l {
		if len(l[i]) < len(r[i]) {
			return -1
		}
		if len(l[i]) > len(r[i]) {
			return 1
		}
		if cmp := strings.Compare(l[i], r[i]); cmp != 0 {
			return cmp
		}
	}
	return 0
}
