package panewire

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"fmt"
	"sort"
	"strings"
	"time"

	"github.com/mgh3326/panewire/internal/claudeaccount"
)

// The account look (hk 10622). When a host's Claude login changes, its running
// Claude panes stop at the account choice or its notice, which herdr reports as
// idle or done, so the 30-minute examination is the only thing that would see
// them. The scan reads such a pane's screen once, stallAccountLookDelay after
// the pane left the working state, and sends one blocked event to the design
// lane naming every pane it found in that pass, plus one info line to each
// other owner lane. Nothing is typed or pressed in a pane. Contract:
// docs/config.md, the stall examination paragraphs.

// stallAccountLookDelay is how long a Claude pane must stay outside the working
// state before its screen is read once.
const stallAccountLookDelay = 2 * time.Minute

// stallAccountLookReads bounds the screen reads one idle episode makes; a read
// that fails counts, so a pane whose reads keep failing is left to the
// examination after this many.
const stallAccountLookReads = 3

// stallAccountCause opens the notice of a 30-minute examination whose screen
// shows the account choice.
const stallAccountCause = "Claude login changed: "

// stallAccountOwnerCause is the cause the owner's info line carries (the
// ownerInfoNotice of hk 5454).
const stallAccountOwnerCause = "claude_account_changed"

// stallAccountLook is one pane's row: the job it was opened for, when the pane
// was first seen outside the working state, the reads made, whether the look is
// finished and whether its notice was sent.
type stallAccountLook struct {
	job   string
	idle  time.Time
	reads int
	done  bool
	named bool
}

// stallAccountFound is a pane whose screen showed the account choice or its
// notice in the pass that found it.
type stallAccountFound struct {
	job, pane, owner string
	idle             time.Time
}

// stallAccountCauseFor is the notice prefix for an examination whose screen
// showed the account choice, and "" otherwise.
func stallAccountCauseFor(prompt bool) string {
	if prompt {
		return stallAccountCause
	}
	return ""
}

// accountPromptOn reports whether a Claude pane's screen shows the account
// choice or its notice. Only Claude panes can show it.
func accountPromptOn(agent HerdrAgentState, screen string) bool {
	return agent.Harness == "claude" && claudeaccount.PromptShown(nodeScreenPlain(screen))
}

func ensureStallAccountLookTable(db *sql.DB) error {
	_, err := db.Exec(`CREATE TABLE IF NOT EXISTS stall_account_looks (pane TEXT PRIMARY KEY, job TEXT NOT NULL, idle_ms INTEGER NOT NULL, reads INTEGER NOT NULL DEFAULT 0, done INTEGER NOT NULL DEFAULT 0, named INTEGER NOT NULL DEFAULT 0)`)
	return err
}

func (s *stallSafetyState) accountLook(ctx context.Context, pane string) (stallAccountLook, bool, error) {
	s.store.mu.Lock()
	defer s.store.mu.Unlock()
	var look stallAccountLook
	var idle int64
	var done, named int
	err := s.store.db.QueryRowContext(ctx, `SELECT job,idle_ms,reads,done,named FROM stall_account_looks WHERE pane=?`, pane).Scan(&look.job, &idle, &look.reads, &done, &named)
	if err == sql.ErrNoRows {
		return stallAccountLook{}, false, nil
	}
	if err != nil {
		return stallAccountLook{}, false, err
	}
	look.idle = time.UnixMilli(idle)
	look.done, look.named = done != 0, named != 0
	return look, true, nil
}

// startAccountLook opens a fresh row for pane: the job and the moment the pane
// was first seen outside the working state.
func (s *stallSafetyState) startAccountLook(ctx context.Context, pane, job string, idle time.Time) error {
	s.store.mu.Lock()
	defer s.store.mu.Unlock()
	_, err := s.store.db.ExecContext(ctx, `INSERT INTO stall_account_looks(pane,job,idle_ms,reads,done,named) VALUES(?,?,?,0,0,0) ON CONFLICT(pane) DO UPDATE SET job=excluded.job,idle_ms=excluded.idle_ms,reads=0,done=0,named=0`, pane, job, idle.UnixMilli())
	return err
}

func (s *stallSafetyState) recordAccountRead(ctx context.Context, pane string, done bool) error {
	s.store.mu.Lock()
	defer s.store.mu.Unlock()
	_, err := s.store.db.ExecContext(ctx, `UPDATE stall_account_looks SET reads=reads+1,done=? WHERE pane=?`, done, pane)
	return err
}

func (s *stallSafetyState) markAccountNamed(ctx context.Context, pane string) error {
	s.store.mu.Lock()
	defer s.store.mu.Unlock()
	_, err := s.store.db.ExecContext(ctx, `UPDATE stall_account_looks SET named=1,done=1 WHERE pane=?`, pane)
	return err
}

// clearAccountLook ends the pane's idle episode: the pane is working again.
func (s *stallSafetyState) clearAccountLook(ctx context.Context, pane string) error {
	s.store.mu.Lock()
	defer s.store.mu.Unlock()
	_, err := s.store.db.ExecContext(ctx, `DELETE FROM stall_account_looks WHERE pane=?`, pane)
	return err
}

// retainAccountLooks drops the rows of panes that herdr no longer lists.
func (s *stallSafetyState) retainAccountLooks(ctx context.Context, agents []HerdrAgentState) error {
	seen := make(map[string]bool, len(agents))
	for _, agent := range agents {
		seen[agent.PaneID] = true
	}
	s.store.mu.Lock()
	defer s.store.mu.Unlock()
	rows, err := s.store.db.QueryContext(ctx, `SELECT pane FROM stall_account_looks`)
	if err != nil {
		return err
	}
	var missing []string
	for rows.Next() {
		var pane string
		if err := rows.Scan(&pane); err != nil {
			_ = rows.Close()
			return err
		}
		if !seen[pane] {
			missing = append(missing, pane)
		}
	}
	err = rows.Err()
	_ = rows.Close()
	if err != nil {
		return err
	}
	for _, pane := range missing {
		if _, err := s.store.db.ExecContext(ctx, `DELETE FROM stall_account_looks WHERE pane=?`, pane); err != nil {
			return err
		}
	}
	return nil
}

// accountLook is the early look for one resolved job on a pane. It returns the
// pane and true when the screen read in this pass shows the account choice; the
// caller sends the notices once the pass is done (noticeAccountPanes). It writes
// only its own row, so the episode, the examination and the skips that follow
// it are unchanged.
func (m *stallSafetyManager) accountLook(ctx context.Context, job HubActiveJob, agent HerdrAgentState, now time.Time) (stallAccountFound, bool, error) {
	if agent.Harness != "claude" || agent.Status == "working" || agent.Status == "unknown" {
		return stallAccountFound{}, false, nil
	}
	look, ok, err := m.state.accountLook(ctx, agent.PaneID)
	if err != nil {
		return stallAccountFound{}, false, err
	}
	if !ok || look.job != job.JobID {
		look = stallAccountLook{job: job.JobID, idle: now}
		if err := m.state.startAccountLook(ctx, agent.PaneID, job.JobID, now); err != nil {
			return stallAccountFound{}, false, err
		}
	}
	if look.done || look.named || now.Before(look.idle.Add(stallAccountLookDelay)) {
		return stallAccountFound{}, false, nil
	}
	readCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	screen, err := m.read(readCtx, agent.PaneID)
	cancel()
	if err != nil {
		return stallAccountFound{}, false, m.state.recordAccountRead(ctx, agent.PaneID, look.reads+1 >= stallAccountLookReads)
	}
	if !claudeaccount.PromptShown(nodeScreenPlain(screen)) {
		return stallAccountFound{}, false, m.state.recordAccountRead(ctx, agent.PaneID, true)
	}
	// The pane stays open until its notice is recorded, so a failed pass is
	// retried at the next pass.
	if err := m.state.recordAccountRead(ctx, agent.PaneID, false); err != nil {
		return stallAccountFound{}, false, err
	}
	return stallAccountFound{job: job.JobID, pane: agent.PaneID, owner: job.OwnerLane, idle: look.idle}, true, nil
}

// noticeAccountPanes sends the pass's account notices. Panes are split into
// events that each fit the typed-line limit, so no pane is dropped from a text:
// the design lane gets one blocked event per chunk of panes, and each other
// owner lane gets one info line per chunk of its own panes. An event's id comes
// from its panes' idle episodes and its CreatedAt from the newest of them, so a
// retried pass writes identical records (a duplicate with the same text is
// accepted by ensureLaneEmitRecord). Panes are marked named only after all their
// events are recorded; a failed pass is retried with the same chunks.
func (m *stallSafetyManager) noticeAccountPanes(ctx context.Context, found []stallAccountFound) error {
	if len(found) == 0 {
		return nil
	}
	sort.Slice(found, func(i, j int) bool {
		if found[i].job != found[j].job {
			return found[i].job < found[j].job
		}
		return found[i].pane < found[j].pane
	})
	host := fleetEventHost()
	designText := func(panes []stallAccountFound) string {
		return fmt.Sprintf("[stall-account] host %s: Claude login changed; %d pane(s) show the account choice or its notice, nothing was typed: %s", host, len(panes), stallAccountPanes(panes, true))
	}
	for _, chunk := range accountChunks(found, designText) {
		id := "stall-account:" + stallAccountID(stallAccountKeys(host, chunk))
		if err := stallLaneEvent(m.root, m.enqueue, m.designLane, id, "blocked", designText(chunk), "", stallAccountAt(chunk), nil); err != nil {
			return err
		}
	}
	byOwner := map[string][]stallAccountFound{}
	var owners []string
	for _, f := range found {
		if f.owner == m.designLane {
			continue
		}
		if _, seen := byOwner[f.owner]; !seen {
			owners = append(owners, f.owner)
		}
		byOwner[f.owner] = append(byOwner[f.owner], f)
	}
	sort.Strings(owners)
	for _, owner := range owners {
		panes := byOwner[owner]
		ownerText := func(part []stallAccountFound) string {
			return fmt.Sprintf("[stall-account] host %s: Claude login changed; %d of your pane(s) show the account choice or its notice, nothing was typed: %s", host, len(part), stallAccountPanes(part, false))
		}
		for _, chunk := range accountChunks(panes, ownerText) {
			id := "stall-account-info:" + stallAccountID(stallAccountKeys(host, chunk))
			if err := stallLaneEvent(m.root, m.enqueue, owner, id, "info", ownerText(chunk), "", stallAccountAt(chunk), stallAccountNotice(chunk)); err != nil {
				return err
			}
		}
	}
	for _, f := range found {
		if err := m.state.markAccountNamed(ctx, f.pane); err != nil {
			return err
		}
	}
	return nil
}

// accountChunks splits panes, in order, into runs whose text, as text builds
// it, fits the typed-line limit. A run is never empty.
func accountChunks(panes []stallAccountFound, text func([]stallAccountFound) string) [][]stallAccountFound {
	var chunks [][]stallAccountFound
	var cur []stallAccountFound
	for _, p := range panes {
		next := append(append([]stallAccountFound{}, cur...), p)
		if len(cur) > 0 && len(text(next)) > laneEventTextLimit {
			chunks = append(chunks, cur)
			cur = []stallAccountFound{p}
			continue
		}
		cur = next
	}
	if len(cur) > 0 {
		chunks = append(chunks, cur)
	}
	return chunks
}

// stallAccountKeys is the episode key of each pane in a chunk.
func stallAccountKeys(host string, panes []stallAccountFound) []string {
	keys := make([]string, 0, len(panes))
	for _, f := range panes {
		keys = append(keys, stallAccountKey(host, f))
	}
	return keys
}

// stallAccountAt is the newest idle episode start in a chunk: a stable time for
// the event's record, so a retry writes the same CreatedAt.
func stallAccountAt(panes []stallAccountFound) time.Time {
	var at time.Time
	for _, f := range panes {
		if f.idle.After(at) {
			at = f.idle
		}
	}
	return at
}

// stallAccountNotice is the owner-notify notice of an info line. It names a job
// only when every pane on the line belongs to that job: the hub applies one
// job's mode to the whole line, so a multi-job line carries none.
func stallAccountNotice(panes []stallAccountFound) *ownerInfoNotice {
	for _, f := range panes[1:] {
		if f.job != panes[0].job {
			return nil
		}
	}
	return ownerNoticeFor(panes[0].job, stallAccountOwnerCause, false)
}

// stallAccountKey identifies one pane's idle episode for the notice ids.
func stallAccountKey(host string, f stallAccountFound) string {
	sum := sha256.Sum256([]byte(fmt.Sprintf("%s\x00%s\x00%s\x00%d", host, f.job, f.pane, f.idle.UnixNano())))
	return hex.EncodeToString(sum[:])
}

// stallAccountID hashes the sorted episode keys of one notice into its event id.
func stallAccountID(keys []string) string {
	sorted := append([]string(nil), keys...)
	sort.Strings(sorted)
	sum := sha256.Sum256([]byte(strings.Join(sorted, "\x00")))
	return hex.EncodeToString(sum[:])
}

// stallAccountPanes lists panes as "job J pane P", with " owner O" when named
// is set, for the notice text.
func stallAccountPanes(panes []stallAccountFound, named bool) string {
	items := make([]string, 0, len(panes))
	for _, f := range panes {
		item := "job " + f.job + " pane " + f.pane
		if named {
			item += " owner " + f.owner
		}
		items = append(items, item)
	}
	return strings.Join(items, "; ")
}
