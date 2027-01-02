package panewire

import "github.com/mgh3326/panewire/internal/fleet"

// logPoolOrder logs, once at the hub's start, the pool order its placements
// use. A file it cannot use is a warning and not a failed start: each placement
// reads the file again and is refused while it stays unusable (docs/config.md,
// "The hub's pool order").
func (h *HubServer) logPoolOrder() {
	policy, err := fleet.StatusPoolPolicy()
	if err != nil {
		h.logger.Warn("hub pool order unusable; placements are refused until it is fixed", "source", policy.Source, "error", err)
		return
	}
	h.logger.Info("hub pool order", "source", policy.Source, "differs_from_builtin", policy.DiffersFromBuiltin)
}
