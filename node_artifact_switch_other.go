//go:build !darwin && !linux

package panewire

func (a *nodeArtifact) publishArtifactLink(staged, installed, _, to string) error {
	return replaceArtifactLink(staged, installed, a.version(to))
}

func (a *nodeArtifact) recoverArtifactLinkExchange(string) error { return nil }

func (a *nodeArtifact) displacedArtifactHead() string { return "" }

func (a *nodeArtifact) preflightArtifactSwitch(_, _ string) error { return nil }
