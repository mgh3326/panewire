//go:build darwin || linux

package panewire

import (
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"syscall"
	"time"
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
		if err := writeArtifactRecordInExistingDir(a.artifactExchangePath(), exchange); err != nil {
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

func (a *nodeArtifact) preflightArtifactSwitch(from, to string) error {
	_, _, err := a.artifactSiblingForSwitch(from, to)
	return err
}

// The link target identifies a managed sibling even if an older executor
// pruned its export. The switch itself validates the new target's export.
func (a *nodeArtifact) artifactSiblingForSwitch(from, to string) (artifactLinkExchange, bool, error) {
	exchange, err := a.readArtifactLinkExchange(from)
	if err != nil {
		return exchange, false, err
	}
	previous := a.directory() + ".prev"
	head := a.artifactLinkHeadAt(previous)
	managed := false
	if head != "" {
		info, err := os.Lstat(a.version(head))
		switch {
		case errors.Is(err, os.ErrNotExist):
			managed = true
		case err != nil:
			return exchange, false, err
		default:
			managed = info.IsDir()
		}
	}
	if _, err := os.Lstat(previous); errors.Is(err, os.ErrNotExist) {
		return exchange, false, nil
	} else if err != nil {
		return exchange, false, err
	}
	if !managed {
		return exchange, false, deferArtifactSwitch(fmt.Errorf("artifact sibling path %q is occupied", previous))
	}
	if head == to {
		return exchange, true, nil
	}
	retryAt := exchange.SwappedAt.Add(artifactDisplacedLinkMinAge)
	if a.now().Before(retryAt) {
		return exchange, false, &artifactSwitchDeferral{retryAt: retryAt}
	}
	return exchange, false, nil
}

func deferArtifactSwitch(cause error) error {
	slog.Warn("artifact switch deferred", "error", cause)
	return &artifactSwitchDeferral{cause: cause}
}

func (a *nodeArtifact) publishArtifactLink(staged, installed, from, to string) error {
	version := a.version(to)
	if from == "" {
		return replaceArtifactLink(staged, installed, version)
	}
	exchange, siblingReady, err := a.artifactSiblingForSwitch(from, to)
	if err != nil {
		return err
	}
	previous := installed + ".prev"
	if !siblingReady {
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
	if err := writeArtifactRecordInExistingDir(a.artifactExchangePath(), exchange); err != nil {
		return err
	}
	if a.beforeVersionExchange != nil {
		a.beforeVersionExchange()
	}
	exchangeLinks := exchangeArtifactLinks
	if a.exchangeVersionLinks != nil {
		exchangeLinks = a.exchangeVersionLinks
	}
	if err := exchangeLinks(previous, installed); err != nil {
		linkErr := &os.LinkError{Op: "exchange", Old: previous, New: installed, Err: err}
		if !errors.Is(err, syscall.EINVAL) && !errors.Is(err, syscall.ENOSYS) && !errors.Is(err, syscall.ENOTSUP) {
			return linkErr
		}
		if renameErr := os.Rename(previous, installed); renameErr != nil {
			return &os.LinkError{Op: "rename", Old: previous, New: installed, Err: renameErr}
		}
	}
	if a.afterVersionExchange != nil {
		a.afterVersionExchange()
	}
	if err := syncArtifactDirectory(filepath.Dir(installed)); err != nil {
		return err
	}
	return writeArtifactRecordInExistingDir(a.artifactExchangePath(), artifactLinkExchange{SwappedAt: a.now()})
}
