package panewire

import (
	"crypto/sha256"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
)

const releaseOutboxDir = "outbox"

func releaseOutboxName(event releasePermitReceipt) string {
	return fmt.Sprintf("%x-%s.json", sha256.Sum256([]byte(event.Order.Attempt)), event.EventID)
}

func (s releaseActivationStore) queueReleaseEvent(event releasePermitReceipt) error {
	reason := releaseEventReason(event.Event)
	if reason == "" || !event.Order.valid() || !validHubRequestID(event.EventID) {
		return errReleasePermitInvalid
	}
	event.Reason = reason
	name := releaseOutboxName(event)
	root, err := os.OpenRoot(s.dir)
	if err != nil {
		return err
	}
	defer root.Close()
	for _, dir := range []string{"events", releaseOutboxDir} {
		var existing releasePermitReceipt
		found, err := readPrivateReleaseRecord(root, filepath.Join(dir, name), releasePermitLimit, &existing)
		if err != nil {
			return err
		}
		if found {
			if existing != event {
				if event.Sealed && event.EventID == releaseEventID(event.Order.Attempt, 0) &&
					!existing.Sealed && existing.Event == "node.release.recovery_blocked" &&
					existing.EventID == event.EventID && existing.Reason == releaseEventReason(existing.Event) &&
					existing.Order == event.Order && existing.GrantSession == event.GrantSession {
					// An older node could already have published its transient
					// observation under this zero-sequence ID.
					event.EventID += "-terminal"
					return s.queueReleaseEvent(event)
				}
				return errors.New("conflicting release event")
			}
			// Retry also verifies directory durability after a failed sync.
			return syncArtifactDirectory(filepath.Join(s.dir, dir))
		}
	}
	if s.beforeEventWrite != nil {
		s.beforeEventWrite()
	}
	return writeArtifactRecord(filepath.Join(s.dir, releaseOutboxDir, name), event)
}

func (h *HubServer) drainReleaseEvents(store releaseActivationStore) {
	store.drainReleaseEvents(h.publishReleaseEvent)
}

// Publication is at least once. A crash after broadcasting but before its
// checkpoint can repeat the stable event ID, and cannot lose the event.
func (s releaseActivationStore) drainReleaseEvents(publish func(releasePermitReceipt)) {
	dir := filepath.Join(s.dir, releaseOutboxDir)
	entries, err := os.ReadDir(dir)
	if err != nil {
		return
	}
	root, err := os.OpenRoot(s.dir)
	if err != nil {
		return
	}
	defer root.Close()
	for _, entry := range entries {
		name := entry.Name()
		if entry.IsDir() || strings.HasPrefix(name, ".") {
			continue
		}
		pending := filepath.Join(releaseOutboxDir, name)
		var event, delivered releasePermitReceipt
		found, err := readPrivateReleaseRecord(root, pending, releasePermitLimit, &event)
		if !found || err != nil || !event.Order.valid() || !validHubRequestID(event.EventID) ||
			releaseEventReason(event.Event) != event.Reason || event.Reason == "" || releaseOutboxName(event) != name {
			continue
		}
		done := filepath.Join("events", name)
		found, err = readPrivateReleaseRecord(root, done, releasePermitLimit, &delivered)
		if err != nil || found && delivered != event {
			continue
		}
		if !found {
			publish(event)
			if err := writeArtifactRecord(filepath.Join(s.dir, done), event); err != nil {
				continue
			}
		} else if err := syncArtifactDirectory(filepath.Join(s.dir, "events")); err != nil {
			continue
		}
		if err := root.Remove(pending); err == nil {
			_ = syncArtifactDirectory(dir)
		}
	}
}
