package panewire

import (
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"time"

	"golang.org/x/sys/unix"
)

const artifactDisplacedLinkMinAge = 10 * time.Second

// The last exchange survives completion of the install journal. PendingHead
// is written before exchange so recovery can resolve it against readlink.
type artifactLinkExchange struct {
	PendingHead string    `json:"pending_head,omitempty"`
	SwappedAt   time.Time `json:"swapped_at,omitzero"`
}

func (a *nodeArtifact) artifactExchangePath() string {
	return a.intentPath + ".switch"
}

func (a *nodeArtifact) readArtifactLinkExchange(installedHead string) (artifactLinkExchange, error) {
	var exchange artifactLinkExchange
	data, err := os.ReadFile(a.artifactExchangePath())
	if errors.Is(err, os.ErrNotExist) {
		return exchange, nil
	}
	if err != nil {
		return exchange, err
	}
	if err := json.Unmarshal(data, &exchange); err != nil {
		return exchange, err
	}
	if exchange.PendingHead != "" && exchange.PendingHead == installedHead {
		// The swap landed but its exact time was lost. Start a full grace
		// period at observation, after making the observed links durable.
		if err := syncArtifactDirectory(filepath.Dir(a.directory())); err != nil {
			return exchange, err
		}
		exchange = artifactLinkExchange{SwappedAt: a.now()}
		if err := writeArtifactRecord(a.artifactExchangePath(), exchange); err != nil {
			return exchange, err
		}
	}
	return exchange, nil
}

func (a *nodeArtifact) recoverArtifactLinkExchange(installedHead string) error {
	_, err := a.readArtifactLinkExchange(installedHead)
	return err
}

func (a *nodeArtifact) displacedArtifactHead() string {
	return a.artifactHeadAt(a.directory() + ".prev")
}

func (a *nodeArtifact) publishArtifactLink(staged, installed, from, to string) error {
	version := a.version(to)
	if from == "" {
		return replaceArtifactLink(staged, installed, version)
	}
	exchange, err := a.readArtifactLinkExchange(from)
	if err != nil {
		return err
	}
	previous := installed + ".prev"
	siblingHead := a.displacedArtifactHead()
	if siblingHead != to {
		if _, err := os.Lstat(previous); err == nil {
			if siblingHead == "" {
				return errors.New("artifact sibling path is occupied")
			}
			retryAt := exchange.SwappedAt.Add(artifactDisplacedLinkMinAge)
			if a.now().Before(retryAt) {
				return &artifactSwitchDeferral{retryAt: retryAt}
			}
		} else if !errors.Is(err, os.ErrNotExist) {
			return err
		}
		if err := os.Symlink(version, staged); err != nil {
			return err
		}
		if a.beforeSiblingReplace != nil {
			a.beforeSiblingReplace()
		}
		if err := os.Rename(staged, previous); err != nil {
			_ = os.Remove(staged)
			return err
		}
		if err := syncArtifactDirectory(filepath.Dir(installed)); err != nil {
			return err
		}
		if a.afterSiblingReplace != nil {
			a.afterSiblingReplace()
		}
	}
	exchange.PendingHead = to
	if err := writeArtifactRecord(a.artifactExchangePath(), exchange); err != nil {
		return err
	}
	if a.beforeVersionExchange != nil {
		a.beforeVersionExchange()
	}
	if err := unix.RenamexNp(previous, installed, unix.RENAME_SWAP); err != nil {
		return &os.LinkError{Op: "rename swap", Old: previous, New: installed, Err: err}
	}
	if a.afterVersionExchange != nil {
		a.afterVersionExchange()
	}
	if err := syncArtifactDirectory(filepath.Dir(installed)); err != nil {
		return err
	}
	return writeArtifactRecord(a.artifactExchangePath(), artifactLinkExchange{SwappedAt: a.now()})
}
