package panewire

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"testing"
	"time"
)

func TestStallCompletedJobNewOrderChecksTaskState(t *testing.T) {
	for _, tc := range []struct {
		name      string
		task      string
		taskErr   error
		wantStall bool
	}{
		{
			name: "merged task",
			task: `{"id":42,"state":"merged","refs":{"job_id":"job-active"}}`,
		},
		{
			name:      "reviewing task",
			task:      `{"id":42,"state":"reviewing","refs":{"job_id":"job-active"}}`,
			wantStall: true,
		},
		{
			name:    "unreadable task",
			taskErr: errors.New("hk unavailable"),
		},
		{
			name:      "task bound to another job",
			task:      `{"id":42,"state":"merged","refs":{"job_id":"other-job"}}`,
			wantStall: true,
		},
		{
			name:      "job has no task",
			wantStall: true,
		},
		{
			name: "canceled category",
			task: `{"id":42,"state":"reviewing","category":"canceled","refs":{"job_id":"job-active"}}`,
		},
		{
			name: "legacy canceled state",
			task: `{"id":42,"state":"canceled","refs":{"job_id":"job-active"}}`,
		},
		{
			name: "legacy completed state",
			task: `{"id":42,"state":"completed","refs":{"job_id":"job-active"}}`,
		},
		{
			name: "legacy duplicate state",
			task: `{"id":42,"state":"duplicate","refs":{"job_id":"job-active"}}`,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rig := newRoleStopRig(t, "implementer", time.Hour, `{"tasks":[{"priority":1,"expected":"4h","refs":{"job_id":"job-active"}}]}`)
			stallSafetyWatcherJournal(t, rig)
			rig.observe("idle", 1, rig.now)
			m := newStallReplayManager(t, rig)
			notes := 0
			m.record = func(context.Context, string, string, string) error {
				notes++
				return nil
			}
			m.hkJob = func(context.Context, string) (map[string]any, error) {
				var taskID any = float64(42)
				if tc.name == "job has no task" {
					taskID = nil
				}
				return map[string]any{"state": "completed", "task_id": taskID}, nil
			}
			m.hkTask = func(context.Context, string) ([]byte, error) {
				if tc.taskErr != nil {
					return nil, tc.taskErr
				}
				return []byte(tc.task), nil
			}
			reads := 0
			m.read = func(context.Context, string) (string, error) {
				reads++
				return "idle screen\nlast screen lines", nil
			}
			agent := HerdrAgentState{PaneID: "workspace:pane-1", WorkspaceID: "workspace", Label: "worker-synthetic", Status: "idle", Harness: "codex"}
			ctx := context.Background()
			if err := m.scan(ctx, []HerdrAgentState{agent}, rig.now); err != nil {
				t.Fatal(err)
			}
			if _, err := writeLaneEmitRecord(rig.q.root, emitRecord{Type: "lane.event", NotifyType: "ready", OwnerLane: "owner", PaneID: agent.PaneID, EventID: "worker-ready", Text: "READY", Epoch: 1, CreatedAt: rig.now.Add(time.Minute).UTC().Format(time.RFC3339Nano)}); err != nil {
				t.Fatal(err)
			}
			writeStallCompletedRecord(t, rig, rig.now.Add(2*time.Minute))
			if err := rig.store.RecordRelayDelivered(ctx, "owner", 7425, agent.PaneID, "new-order", rig.now.Add(10*time.Minute)); err != nil {
				t.Fatal(err)
			}
			if err := m.scan(ctx, []HerdrAgentState{agent}, rig.now.Add(41*time.Minute)); err != nil {
				t.Fatal(err)
			}
			if tc.taskErr != nil {
				tc.taskErr = nil
				tc.task = `{"id":42,"state":"merged","refs":{"job_id":"job-active"}}`
				if err := m.scan(ctx, []HerdrAgentState{agent}, rig.now.Add(42*time.Minute)); err != nil {
					t.Fatal(err)
				}
			}
			design, _, _ := stallNoticesByLane(rig.owner, "panewire-design", "owner")
			if got := len(design) > 0; got != tc.wantStall {
				t.Fatalf("blocked event present=%t, want %t: %+v", got, tc.wantStall, rig.owner)
			}
			wantReads := 0
			if tc.wantStall {
				wantReads = 1
			}
			if reads != wantReads {
				t.Fatalf("screen reads=%d, want %d", reads, wantReads)
			}
			wantEvents, wantNotes := 0, 0
			if tc.wantStall {
				wantEvents, wantNotes = 2, 1
			}
			if len(rig.owner) != wantEvents || notes != wantNotes {
				t.Fatalf("events=%+v examination notes=%d, want %d events and %d notes", rig.owner, notes, wantEvents, wantNotes)
			}
		})
	}
}

func TestStallCompletedJobRefreshesTaskWhenExaminationBecomesDue(t *testing.T) {
	rig := newRoleStopRig(t, "implementer", time.Hour, `{"tasks":[{"priority":1,"expected":"4h","refs":{"job_id":"job-active"}}]}`)
	stallSafetyWatcherJournal(t, rig)
	rig.observe("idle", 1, rig.now)
	m := newStallReplayManager(t, rig)
	status := "reviewing"
	taskReads := 0
	m.hkJob = func(context.Context, string) (map[string]any, error) {
		return map[string]any{"state": "completed", "task_id": float64(42)}, nil
	}
	m.hkTask = func(context.Context, string) ([]byte, error) {
		taskReads++
		return []byte(fmt.Sprintf(`{"id":42,"state":%q,"refs":{"job_id":"job-active"}}`, status)), nil
	}
	reads := 0
	m.read = func(context.Context, string) (string, error) {
		reads++
		return "idle screen\nlast screen lines", nil
	}
	agent := HerdrAgentState{PaneID: "workspace:pane-1", WorkspaceID: "workspace", Label: "worker-synthetic", Status: "idle", Harness: "codex"}
	ctx := context.Background()
	if err := m.scan(ctx, []HerdrAgentState{agent}, rig.now); err != nil {
		t.Fatal(err)
	}
	if _, err := writeLaneEmitRecord(rig.q.root, emitRecord{Type: "lane.event", NotifyType: "ready", OwnerLane: "owner", PaneID: agent.PaneID, EventID: "worker-ready", Text: "READY", Epoch: 1, CreatedAt: rig.now.Add(time.Minute).UTC().Format(time.RFC3339Nano)}); err != nil {
		t.Fatal(err)
	}
	writeStallCompletedRecord(t, rig, rig.now)
	if err := rig.store.RecordRelayDelivered(ctx, "owner", 7425, agent.PaneID, "new-order", rig.now.Add(time.Minute)); err != nil {
		t.Fatal(err)
	}
	if err := m.scan(ctx, []HerdrAgentState{agent}, rig.now.Add(10*time.Minute)); err != nil {
		t.Fatal(err)
	}
	status = "merged"
	if err := m.scan(ctx, []HerdrAgentState{agent}, rig.now.Add(32*time.Minute)); err != nil {
		t.Fatal(err)
	}
	if taskReads != 2 {
		t.Fatalf("task reads=%d, want initial and due-time refresh", taskReads)
	}
	if reads != 0 {
		t.Fatalf("screen reads=%d, want none after task became terminal", reads)
	}
	design, _, _ := stallNoticesByLane(rig.owner, "panewire-design", "owner")
	if len(design) != 0 {
		t.Fatalf("terminal task produced a stall notice: %+v", design)
	}
}

func TestStallCompletedJobRechecksTerminalTaskForFreshOrder(t *testing.T) {
	rig := newRoleStopRig(t, "implementer", time.Hour, `{"tasks":[{"priority":1,"expected":"4h","refs":{"job_id":"job-active"}}]}`)
	stallSafetyWatcherJournal(t, rig)
	rig.observe("idle", 1, rig.now)
	m := newStallReplayManager(t, rig)
	status := "merged"
	taskReads, screenReads := 0, 0
	m.hkJob = func(context.Context, string) (map[string]any, error) {
		return map[string]any{"state": "completed", "task_id": float64(42)}, nil
	}
	m.hkTask = func(context.Context, string) ([]byte, error) {
		taskReads++
		return []byte(fmt.Sprintf(`{"id":42,"state":%q,"refs":{"job_id":"job-active"}}`, status)), nil
	}
	m.read = func(context.Context, string) (string, error) {
		screenReads++
		return "idle screen\nlast screen lines", nil
	}
	agent := HerdrAgentState{PaneID: "workspace:pane-1", WorkspaceID: "workspace", Label: "worker-synthetic", Status: "idle", Harness: "codex"}
	ctx := context.Background()
	if err := m.scan(ctx, []HerdrAgentState{agent}, rig.now); err != nil {
		t.Fatal(err)
	}
	if _, err := writeLaneEmitRecord(rig.q.root, emitRecord{Type: "lane.event", NotifyType: "ready", OwnerLane: "owner", PaneID: agent.PaneID, EventID: "worker-ready", Text: "READY", Epoch: 1, CreatedAt: rig.now.Add(time.Minute).UTC().Format(time.RFC3339Nano)}); err != nil {
		t.Fatal(err)
	}
	writeStallCompletedRecord(t, rig, rig.now.Add(2*time.Minute))
	if err := rig.store.RecordRelayDelivered(ctx, "owner", 7425, agent.PaneID, "first-order", rig.now.Add(10*time.Minute)); err != nil {
		t.Fatal(err)
	}
	if err := m.scan(ctx, []HerdrAgentState{agent}, rig.now.Add(11*time.Minute)); err != nil {
		t.Fatal(err)
	}
	status = "reviewing"
	if err := rig.store.RecordRelayDelivered(ctx, "owner", 7426, agent.PaneID, "fresh-order", rig.now.Add(20*time.Minute)); err != nil {
		t.Fatal(err)
	}
	if err := m.scan(ctx, []HerdrAgentState{agent}, rig.now.Add(21*time.Minute)); err != nil {
		t.Fatal(err)
	}
	if taskReads != 2 || screenReads != 0 {
		t.Fatalf("fresh order was not rechecked before its due time: task reads=%d screen reads=%d, want 2/0", taskReads, screenReads)
	}
	if err := m.scan(ctx, []HerdrAgentState{agent}, rig.now.Add(51*time.Minute)); err != nil {
		t.Fatal(err)
	}
	if taskReads != 3 || screenReads != 1 {
		t.Fatalf("reopened task due scan: task reads=%d screen reads=%d, want 3/1", taskReads, screenReads)
	}
	design, _, _ := stallNoticesByLane(rig.owner, "panewire-design", "owner")
	if len(design) == 0 {
		t.Fatal("reopened task's due stall was not reported")
	}
}

func TestStallCompletedTaskDefersWhenReadBudgetIsExhausted(t *testing.T) {
	rig := newRoleStopRig(t, "implementer", time.Hour, `{"tasks":[]}`)
	rig.observe("idle", 1, rig.now)
	stallSafetyWatcherJournal(t, rig)
	m := newStallReplayManager(t, rig)
	oldByPane := map[string]HubActiveJob{}
	agents := make([]HerdrAgentState, 0, stallSafetyConfirmPerPass+1)
	for i := 1; i <= stallSafetyConfirmPerPass; i++ {
		pane := fmt.Sprintf("workspace:old-%d", i)
		job := HubActiveJob{JobID: fmt.Sprintf("old-%d", i), OwnerLane: "owner", Pane: pane}
		oldByPane[pane] = job
		agents = append(agents, HerdrAgentState{PaneID: pane, Status: "idle"})
	}
	agent := HerdrAgentState{PaneID: "workspace:pane-1", WorkspaceID: "workspace", Label: "worker-synthetic", Status: "idle", Harness: "codex"}
	agents = append(agents, agent)
	var oldJobs map[string]HubActiveJob = oldByPane
	m.lookup = func(context.Context, string) (HubActiveJob, bool, error) { return HubActiveJob{}, false, nil }
	m.sequence = func(context.Context, string) (int64, string, error) { return 1, "idle", nil }
	m.oldJobs = func(context.Context, time.Time) map[string]HubActiveJob { return oldJobs }
	m.completedJob = func(_ context.Context, pane string) (HubActiveJob, bool, error) {
		if pane == agent.PaneID {
			return HubActiveJob{JobID: "job-active", OwnerLane: "owner"}, true, nil
		}
		return HubActiveJob{}, false, nil
	}
	now := rig.now.Add(time.Hour)
	m.lastComplete = func(context.Context, string, string) (time.Time, bool, error) {
		return now.Add(-2 * time.Hour), true, nil
	}
	m.lastDone = func(context.Context, HubActiveJob) (time.Time, bool) { return time.Time{}, false }
	m.lastDelivery = func(context.Context, HubActiveJob, string, bool) (time.Time, error) {
		return now.Add(-time.Minute), nil
	}
	hkTaskReads, screenReads := 0, 0
	m.hkJob = func(_ context.Context, job string) (map[string]any, error) {
		if strings.HasPrefix(job, "old-") {
			return nil, errors.New("old job not readable")
		}
		return map[string]any{"state": "completed", "task_id": float64(42)}, nil
	}
	m.hkTask = func(context.Context, string) ([]byte, error) {
		hkTaskReads++
		return []byte(`{"id":42,"state":"reviewing","refs":{"job_id":"job-active"}}`), nil
	}
	m.read = func(context.Context, string) (string, error) {
		screenReads++
		return "idle screen", nil
	}
	if err := m.scan(context.Background(), agents, now); err != nil {
		t.Fatal(err)
	}
	if screenReads != 0 || hkTaskReads != 0 {
		t.Fatalf("exhausted budget examined the candidate: task reads=%d screen reads=%d", hkTaskReads, screenReads)
	}
	if len(m.completedTasks) != 0 {
		t.Fatalf("exhausted budget cached a verdict: %+v", m.completedTasks)
	}
	oldJobs = nil
	if err := m.scan(context.Background(), agents, now.Add(31*time.Minute)); err != nil {
		t.Fatal(err)
	}
	if hkTaskReads != 1 || screenReads != 1 {
		t.Fatalf("deferred candidate retry: task reads=%d screen reads=%d, want 1/1", hkTaskReads, screenReads)
	}
}

func TestStallCompletedTaskOverdueRefreshGetsReadBudgetPriority(t *testing.T) {
	rig := newRoleStopRig(t, "implementer", time.Hour, `{"tasks":[]}`)
	rig.observe("idle", 1, rig.now)
	stallSafetyWatcherJournal(t, rig)
	m := newStallReplayManager(t, rig)
	oldJobs := map[string]HubActiveJob{}
	agents := make([]HerdrAgentState, 0, stallSafetyConfirmPerPass+1)
	for i := 1; i <= stallSafetyConfirmPerPass; i++ {
		pane := fmt.Sprintf("workspace:old-%d", i)
		job := HubActiveJob{JobID: fmt.Sprintf("old-%d", i), OwnerLane: "owner", Pane: pane}
		oldJobs[pane] = job
		agents = append(agents, HerdrAgentState{PaneID: pane, Status: "idle"})
	}
	agent := HerdrAgentState{PaneID: "workspace:pane-1", WorkspaceID: "workspace", Label: "worker-synthetic", Status: "idle", Harness: "codex"}
	agents = append(agents, agent)
	m.lookup = func(context.Context, string) (HubActiveJob, bool, error) { return HubActiveJob{}, false, nil }
	m.sequence = func(context.Context, string) (int64, string, error) { return 1, "idle", nil }
	m.oldJobs = func(context.Context, time.Time) map[string]HubActiveJob { return oldJobs }
	m.completedJob = func(_ context.Context, pane string) (HubActiveJob, bool, error) {
		if pane == agent.PaneID {
			return HubActiveJob{JobID: "job-active", OwnerLane: "owner"}, true, nil
		}
		return HubActiveJob{}, false, nil
	}
	now := rig.now.Add(time.Hour)
	m.lastComplete = func(context.Context, string, string) (time.Time, bool, error) {
		return now.Add(-2 * time.Hour), true, nil
	}
	m.lastDone = func(context.Context, HubActiveJob) (time.Time, bool) { return time.Time{}, false }
	m.lastDelivery = func(context.Context, HubActiveJob, string, bool) (time.Time, error) {
		return now.Add(-time.Hour), nil
	}
	m.completedTasks["job-active"] = stallSafetyTaskVerdict{terminal: false, at: now.Add(-20 * time.Minute)}
	hkTaskReads, screenReads := 0, 0
	m.hkJob = func(_ context.Context, job string) (map[string]any, error) {
		if strings.HasPrefix(job, "old-") {
			return nil, errors.New("old job not readable")
		}
		return map[string]any{"state": "completed", "task_id": float64(42)}, nil
	}
	m.hkTask = func(context.Context, string) ([]byte, error) {
		hkTaskReads++
		return []byte(`{"id":42,"state":"merged","refs":{"job_id":"job-active"}}`), nil
	}
	m.read = func(context.Context, string) (string, error) {
		screenReads++
		return "idle screen", nil
	}
	if err := m.scan(context.Background(), agents, now); err != nil {
		t.Fatal(err)
	}
	if hkTaskReads != 1 || screenReads != 0 {
		t.Fatalf("overdue candidate did not get budget priority: task reads=%d screen reads=%d, want 1/0", hkTaskReads, screenReads)
	}
}

func TestStallCompletedTaskReadBudgetRotatesAcrossDueCandidates(t *testing.T) {
	rig := newRoleStopRig(t, "implementer", time.Hour, `{"tasks":[]}`)
	stallSafetyWatcherJournal(t, rig)
	m := newStallReplayManager(t, rig)
	base := rig.now
	agents := make([]HerdrAgentState, 0, stallSafetyConfirmPerPass+1)
	tasks := make(map[string]string)
	taskForJob := make(map[string]string)
	jobs := make(map[string]HubActiveJob)
	for i := 1; i <= stallSafetyConfirmPerPass+1; i++ {
		pane := fmt.Sprintf("workspace:pane-%d", i)
		jobID := fmt.Sprintf("job-%d", i)
		tasks[fmt.Sprintf("%d", i)] = jobID
		taskForJob[jobID] = fmt.Sprintf("%d", i)
		jobs[pane] = HubActiveJob{JobID: jobID, OwnerLane: "owner", Pane: pane}
		harness := "claude"
		if i == stallSafetyConfirmPerPass+1 {
			harness = "codex"
		}
		agents = append(agents, HerdrAgentState{PaneID: pane, WorkspaceID: "workspace", Label: "worker-synthetic", Status: "idle", Harness: harness})
	}
	m.lookup = func(context.Context, string) (HubActiveJob, bool, error) { return HubActiveJob{}, false, nil }
	m.completedJob = func(_ context.Context, pane string) (HubActiveJob, bool, error) {
		job, ok := jobs[pane]
		return job, ok, nil
	}
	m.oldJobs = func(context.Context, time.Time) map[string]HubActiveJob { return nil }
	m.signalled = func(context.Context, HubActiveJob) (string, bool, error) { return "", false, nil }
	m.escalated = func(context.Context, HubActiveJob) (bool, error) { return false, nil }
	m.sequence = func(context.Context, string) (int64, string, error) { return 1, "idle", nil }
	m.busy = func(context.Context, HubActiveJob, HerdrAgentState) (bool, error) { return false, nil }
	m.lastComplete = func(context.Context, string, string) (time.Time, bool, error) {
		return base.Add(-2 * time.Minute), true, nil
	}
	m.lastDone = func(context.Context, HubActiveJob) (time.Time, bool) { return time.Time{}, false }
	m.lastDelivery = func(context.Context, HubActiveJob, string, bool) (time.Time, error) {
		return base.Add(-time.Minute), nil
	}
	hkTaskReads := 0
	m.hkJob = func(_ context.Context, jobID string) (map[string]any, error) {
		if taskID, ok := taskForJob[jobID]; ok {
			return map[string]any{"state": "completed", "task_id": taskID}, nil
		}
		return nil, errors.New("unexpected job")
	}
	m.hkTask = func(_ context.Context, taskID string) ([]byte, error) {
		hkTaskReads++
		jobID := tasks[taskID]
		return []byte(fmt.Sprintf(`{"id":%s,"state":"reviewing","refs":{"job_id":%q}}`, taskID, jobID)), nil
	}
	var lastPaneScreenReads int
	m.read = func(_ context.Context, pane string) (string, error) {
		if pane == agents[len(agents)-1].PaneID {
			lastPaneScreenReads++
		}
		if pane != agents[len(agents)-1].PaneID {
			return "✻ Baked for 34s · done 2:17 AM · 1 shell still running\n❯", nil
		}
		return "idle screen", nil
	}
	if err := m.scan(context.Background(), agents, base); err != nil {
		t.Fatal(err)
	}
	if hkTaskReads != stallSafetyConfirmPerPass || lastPaneScreenReads != 0 {
		t.Fatalf("first pass task reads=%d last-pane screens=%d, want %d/0", hkTaskReads, lastPaneScreenReads, stallSafetyConfirmPerPass)
	}
	if err := m.scan(context.Background(), agents, base.Add(31*time.Minute)); err != nil {
		t.Fatal(err)
	}
	if hkTaskReads != 2*stallSafetyConfirmPerPass || lastPaneScreenReads != 1 {
		t.Fatalf("rotated pass task reads=%d last-pane screens=%d, want %d/1", hkTaskReads, lastPaneScreenReads, 2*stallSafetyConfirmPerPass)
	}
}

func TestStallCompletedTaskUnreadDefersThenReportsOnce(t *testing.T) {
	for _, tc := range []struct {
		name string
		read string
	}{
		{name: "job read", read: "hk_job"},
		{name: "task read", read: "hk_task"},
		{name: "task body parse", read: "hk_task_parse"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rig := newRoleStopRig(t, "implementer", time.Hour, `{"tasks":[{"priority":1,"expected":"4h","refs":{"job_id":"job-active"}}]}`)
			stallSafetyWatcherJournal(t, rig)
			rig.observe("idle", 1, rig.now)
			m := newStallReplayManager(t, rig)
			var logs bytes.Buffer
			m.logger = slog.New(slog.NewTextHandler(&logs, nil))
			m.hkJob = func(context.Context, string) (map[string]any, error) {
				if tc.read == "hk_job" {
					return nil, errors.New("private hk error")
				}
				return map[string]any{"state": "completed", "task_id": float64(42)}, nil
			}
			m.hkTask = func(context.Context, string) ([]byte, error) {
				if tc.read == "hk_task" {
					return nil, errors.New("private hk error")
				}
				if tc.read == "hk_task_parse" {
					return []byte(`{"state":`), nil
				}
				return []byte(`{"id":42,"state":"merged","refs":{"job_id":"job-active"}}`), nil
			}
			m.read = func(context.Context, string) (string, error) { return "idle screen", nil }
			agent := HerdrAgentState{PaneID: "workspace:pane-1", WorkspaceID: "workspace", Label: "worker-synthetic", Status: "idle", Harness: "codex"}
			ctx := context.Background()
			if err := m.scan(ctx, []HerdrAgentState{agent}, rig.now); err != nil {
				t.Fatal(err)
			}
			if _, err := writeLaneEmitRecord(rig.q.root, emitRecord{Type: "lane.event", NotifyType: "ready", OwnerLane: "owner", PaneID: agent.PaneID, EventID: "worker-ready", Text: "READY", Epoch: 1, CreatedAt: rig.now.Add(time.Minute).UTC().Format(time.RFC3339Nano)}); err != nil {
				t.Fatal(err)
			}
			writeStallCompletedRecord(t, rig, rig.now.Add(2*time.Minute))
			if err := rig.store.RecordRelayDelivered(ctx, "owner", 7425, agent.PaneID, "new-order", rig.now.Add(10*time.Minute)); err != nil {
				t.Fatal(err)
			}
			for _, minute := range []int{41, 50} {
				if err := m.scan(ctx, []HerdrAgentState{agent}, rig.now.Add(time.Duration(minute)*time.Minute)); err != nil {
					t.Fatal(err)
				}
				design, _, _ := stallNoticesByLane(rig.owner, "panewire-design", "owner")
				if len(design) != 0 {
					t.Fatalf("notice before unread grace elapsed at minute %d: %+v", minute, design)
				}
			}
			if err := m.scan(ctx, []HerdrAgentState{agent}, rig.now.Add(51*time.Minute)); err != nil {
				t.Fatal(err)
			}
			design, _, _ := stallNoticesByLane(rig.owner, "panewire-design", "owner")
			if len(design) != 1 || !strings.Contains(design[0].Text, "task state unread") {
				t.Fatalf("expired unread grace notice=%+v, want one unread notice", design)
			}
			if got := strings.Count(logs.String(), "stall safety completed task hk read failed"); got != 1 {
				t.Fatalf("hk failure warnings=%d, want one: %s", got, logs.String())
			}
			if got := strings.Count(logs.String(), "stall safety completed task due examination"); got != 1 || !strings.Contains(logs.String(), "state=unread") {
				t.Fatalf("due examination info count=%d, want one unread state: %s", got, logs.String())
			}
			wantRead := tc.read
			if wantRead == "hk_task_parse" {
				wantRead = "hk_task"
			}
			if !strings.Contains(logs.String(), "read="+wantRead) || strings.Contains(logs.String(), "private hk error") {
				t.Fatalf("warning did not safely identify the read: %s", logs.String())
			}
		})
	}
}

func TestStallCompletedTaskSuccessfulReadResetsUnreadGrace(t *testing.T) {
	var logs bytes.Buffer
	m := &stallSafetyManager{
		limit:          30 * time.Minute,
		logger:         slog.New(slog.NewTextHandler(&logs, nil)),
		completedTasks: map[string]stallSafetyTaskVerdict{},
	}
	readErr := true
	m.hkJob = func(context.Context, string) (map[string]any, error) {
		return map[string]any{"task_id": float64(42)}, nil
	}
	m.hkTask = func(context.Context, string) ([]byte, error) {
		if readErr {
			return nil, errors.New("private hk error")
		}
		return []byte(`{"id":42,"state":"reviewing","refs":{"job_id":"job-active"}}`), nil
	}
	orderAt := time.Date(2026, 12, 23, 0, 0, 0, 0, time.UTC)
	job := HubActiveJob{JobID: "job-active", Pane: "workspace:pane-1"}
	check := func(at time.Time, wantDeferred bool) {
		t.Helper()
		m.confirmPass = 0
		_, deferred := m.completedTask(context.Background(), job, at, orderAt, true)
		if deferred != wantDeferred {
			t.Fatalf("completedTask at %s deferred=%t, want %t", at, deferred, wantDeferred)
		}
	}
	check(orderAt.Add(31*time.Minute), true)
	readErr = false
	check(orderAt.Add(36*time.Minute), false)
	readErr = true
	check(orderAt.Add(37*time.Minute), true)
	check(orderAt.Add(46*time.Minute), true)
	check(orderAt.Add(47*time.Minute), false)
	if got := strings.Count(logs.String(), "stall safety completed task hk read failed"); got != 2 {
		t.Fatalf("warnings=%d, want one per failure episode: %s", got, logs.String())
	}
}

func TestStallCompletedTaskNeverReadPrecedesFailedRead(t *testing.T) {
	rig := newRoleStopRig(t, "implementer", time.Hour, `{"tasks":[]}`)
	m := newStallReplayManager(t, rig)
	now := rig.now.Add(time.Hour)
	failed := HerdrAgentState{PaneID: "workspace:failed", Status: "idle"}
	fresh := HerdrAgentState{PaneID: "workspace:fresh", Status: "idle"}
	jobs := map[string]HubActiveJob{
		failed.PaneID: {JobID: "failed-job", OwnerLane: "owner"},
		fresh.PaneID:  {JobID: "fresh-job", OwnerLane: "owner"},
	}
	m.lookup = func(context.Context, string) (HubActiveJob, bool, error) { return HubActiveJob{}, false, nil }
	m.completedJob = func(_ context.Context, pane string) (HubActiveJob, bool, error) {
		job, ok := jobs[pane]
		return job, ok, nil
	}
	m.lastComplete = func(context.Context, string, string) (time.Time, bool, error) {
		return now.Add(-2 * time.Hour), true, nil
	}
	m.lastDone = func(context.Context, HubActiveJob) (time.Time, bool) { return time.Time{}, false }
	m.lastDelivery = func(context.Context, HubActiveJob, string, bool) (time.Time, error) {
		return now.Add(-time.Hour), nil
	}
	m.completedTasks["failed-job"] = stallSafetyTaskVerdict{
		failed: true, orderAt: now.Add(-time.Hour), failureSince: now.Add(-time.Minute),
	}
	ordered := m.prioritizeCompletedTaskRefreshes(context.Background(), []HerdrAgentState{failed, fresh}, now)
	if len(ordered) != 2 || ordered[0].PaneID != fresh.PaneID {
		t.Fatalf("completed-task read order=%+v, want never-read job first", ordered)
	}
}

func TestStallCompletedTaskFailedReadRotatesWithCachedNonterminal(t *testing.T) {
	rig := newRoleStopRig(t, "implementer", time.Hour, `{"tasks":[]}`)
	m := newStallReplayManager(t, rig)
	now := rig.now.Add(2 * time.Hour)
	orderAt := now.Add(-time.Hour)
	agents := make([]HerdrAgentState, 0, stallSafetyConfirmPerPass+1)
	jobs := make(map[string]HubActiveJob)
	for i := 1; i <= stallSafetyConfirmPerPass+1; i++ {
		pane := fmt.Sprintf("workspace:rotate-%d", i)
		jobID := fmt.Sprintf("rotate-job-%d", i)
		agents = append(agents, HerdrAgentState{PaneID: pane, Status: "idle"})
		jobs[pane] = HubActiveJob{JobID: jobID, OwnerLane: "owner"}
		m.completedTasks[jobID] = stallSafetyTaskVerdict{
			at: now.Add(-time.Minute), orderAt: orderAt, failed: i == stallSafetyConfirmPerPass+1,
		}
	}
	m.lookup = func(context.Context, string) (HubActiveJob, bool, error) { return HubActiveJob{}, false, nil }
	m.completedJob = func(_ context.Context, pane string) (HubActiveJob, bool, error) {
		job, ok := jobs[pane]
		return job, ok, nil
	}
	m.lastComplete = func(context.Context, string, string) (time.Time, bool, error) {
		return now.Add(-2 * time.Hour), true, nil
	}
	m.lastDone = func(context.Context, HubActiveJob) (time.Time, bool) { return time.Time{}, false }
	m.lastDelivery = func(context.Context, HubActiveJob, string, bool) (time.Time, error) {
		return orderAt, nil
	}
	rotated := append(append([]HerdrAgentState{}, agents[1:]...), agents[0])
	ordered := m.prioritizeCompletedTaskRefreshes(context.Background(), rotated, now)
	if len(ordered) <= stallSafetyConfirmPerPass || ordered[stallSafetyConfirmPerPass-1].PaneID != agents[len(agents)-1].PaneID {
		t.Fatalf("rotated order=%+v, want failed candidate within first %d", ordered, stallSafetyConfirmPerPass)
	}
}

func TestStallCompletedTaskGraceExpirySurvivesExhaustedBudget(t *testing.T) {
	orderAt := time.Date(2026, 12, 23, 0, 0, 0, 0, time.UTC)
	now := orderAt.Add(41 * time.Minute)
	m := &stallSafetyManager{
		limit:       30 * time.Minute,
		confirmPass: stallSafetyConfirmPerPass,
		completedTasks: map[string]stallSafetyTaskVerdict{
			"job-active": {failed: true, orderAt: orderAt, failureSince: now.Add(-stallSafetyTaskReadGrace)},
		},
	}
	terminal, deferred := m.completedTask(context.Background(), HubActiveJob{JobID: "job-active"}, now, orderAt, true)
	if terminal || deferred {
		t.Fatalf("expired unread task with exhausted budget: terminal=%t deferred=%t, want false/false", terminal, deferred)
	}
}
