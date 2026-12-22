package panewire

import (
	"cmp"
	"slices"
	"time"

	"github.com/mgh3326/panewire/internal/fleet"
)

// orderQuotaScan sorts successors into the order the reconcile pass visits them
// and forgets the visits of jobs no longer listed. The order is in
// docs/quota-stop.md: first the successors sent to a node no more than the
// watcher's grace ago, then the others, each group least recently visited first
// (never visited before any visit) and then oldest first.
func (h *HubServer) orderQuotaScan(successors []hubSpawnTask) {
	now := h.now()
	urgent := func(task hubSpawnTask) bool {
		return quotaSuccessorSent(task) && now.Sub(task.Created) <= fleet.QuotaStopHandOffGrace
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	visited := make(map[string]time.Time, len(successors))
	for _, successor := range successors {
		if at, ok := h.quotaVisited[successor.Job]; ok {
			visited[successor.Job] = at
		}
	}
	h.quotaVisited = visited
	slices.SortStableFunc(successors, func(a, b hubSpawnTask) int {
		if first := urgent(a); first != urgent(b) {
			if first {
				return -1
			}
			return 1
		}
		return cmp.Or(visited[a.Job].Compare(visited[b.Job]), a.Created.Compare(b.Created))
	})
}

// noteQuotaScanVisit records that the reconcile pass started on job.
func (h *HubServer) noteQuotaScanVisit(job string) {
	at := h.now()
	h.mu.Lock()
	defer h.mu.Unlock()
	h.quotaVisited[job] = at
}
