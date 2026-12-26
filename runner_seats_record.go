package panewire

import (
	"context"
	"encoding/json"
	"slices"
	"sync"
	"time"
)

// The CI runner seat pass and its record (docs/runner-seats.md): once a minute
// the hub decides, logs each change and keeps one handoffkeep document per
// repository and UTC date. It starts no process and calls nothing but hk.

const (
	runnerSeatDocPrefix  = "ops/runner-seats/"
	runnerSeatVersion    = 1
	runnerSeatPassEvery  = time.Minute
	runnerSeatChangesMax = 500
	// runnerSeatTick is how often the loop asks the hub clock whether a pass
	// is due.
	runnerSeatTick = time.Second
)

type runnerSeatRecord struct {
	V          int                   `json:"v"`
	Mode       string                `json:"mode"`
	At         time.Time             `json:"at"`
	Seats      []runnerSeatRow       `json:"seats"`
	Changes    []runnerSeatChangeRow `json:"changes"`
	ChangesCut int                   `json:"changes_cut"`
}

type runnerSeatRow struct {
	Runner  string             `json:"runner"`
	Machine string             `json:"machine"`
	Label   string             `json:"label"`
	Open    bool               `json:"open"`
	Since   time.Time          `json:"since"`
	Reason  string             `json:"reason"`
	Figures *runnerSeatFigures `json:"figures"`
}

type runnerSeatChangeRow struct {
	Time    time.Time         `json:"time"`
	Runner  string            `json:"runner"`
	Label   string            `json:"label"`
	Open    bool              `json:"open"`
	Reason  string            `json:"reason"`
	Figures runnerSeatFigures `json:"figures"`
}

// runnerSeatDay is one repository's record of one UTC date.
type runnerSeatDay struct {
	date string
	// seats are as of the date's last pass.
	seats   []runnerSeatRow
	changes []runnerSeatChangeRow
	cut     int
	// added counts the changes of this process and written how many of them a
	// write has carried: the difference is owed.
	added, written int
	// writtenHour is the clock hour of the last write that succeeded.
	writtenHour time.Time
	writing     bool
}

func (day *runnerSeatDay) add(changes ...runnerSeatChangeRow) {
	day.changes = append(day.changes, changes...)
	if over := len(day.changes) - runnerSeatChangesMax; over > 0 {
		day.changes = slices.Delete(day.changes, 0, over)
		day.cut += over
	}
}

type runnerSeatRepositoryRecord struct {
	// day is nil until the start read has an answer.
	day *runnerSeatDay
	// ended are past dates that still owe changes.
	ended []*runnerSeatDay
	// failing marks a write failure streak, which is logged once.
	failing bool
}

// runnerSeatState is nil when the feature is off. last, seats, since, warned
// and readFailing belong to the pass loop alone; mu guards repositories, which
// the writes also touch, and is never held across an hk call.
type runnerSeatState struct {
	settings    *runnerSeatSettings
	last        time.Time
	seats       map[runnerSeatKey]runnerSeat
	since       map[runnerSeatKey]time.Time
	warned      map[string]bool
	readFailing bool

	mu           sync.Mutex
	repositories []*runnerSeatRepositoryRecord // by settings.repositories
}

func newRunnerSeatState(settings *runnerSeatSettings) *runnerSeatState {
	state := &runnerSeatState{
		settings: settings,
		seats:    make(map[runnerSeatKey]runnerSeat),
		since:    make(map[runnerSeatKey]time.Time),
		warned:   make(map[string]bool),
	}
	for range settings.repositories {
		state.repositories = append(state.repositories, &runnerSeatRepositoryRecord{})
	}
	return state
}

func runnerSeatDocKey(repository, date string) string {
	return runnerSeatDocPrefix + runnerSeatSlug(repository) + "/" + date
}

// runRunnerSeats runs the passes until ctx ends. It returns at once when the
// feature is off.
func (h *HubServer) runRunnerSeats(ctx context.Context) {
	if h.runnerSeats == nil {
		return
	}
	ticker := time.NewTicker(runnerSeatTick)
	defer ticker.Stop()
	for {
		h.tickRunnerSeats(ctx)
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

// tickRunnerSeats runs a pass when one is due on the hub's clock; a late one
// counts once. It never waits for a write.
func (h *HubServer) tickRunnerSeats(ctx context.Context) {
	st := h.runnerSeats
	if st == nil {
		return
	}
	now := h.now().UTC()
	// A clock that stepped back does not hold the next pass.
	if !st.last.IsZero() && !now.Before(st.last) && now.Sub(st.last) < runnerSeatPassEvery {
		return
	}
	st.last = now
	if !h.readRunnerSeats(ctx, now) {
		return
	}
	figures := h.runnerSeatFiguresByMachine(now)
	seats, changes := decideRunnerSeats(st.settings, figures, st.seats)
	st.seats = seats
	for _, change := range changes {
		st.since[change.key] = now
		seat := "closed"
		if change.open {
			seat = "open"
		}
		h.logger.Info("ci runner seat changed", "repository", change.key.repository, "runner", change.key.runner, "label", change.key.label,
			"seat", seat, "reason", change.reason, "load_per_core", change.figures.LoadPerCore, "swap_pct", change.figures.SwapPct,
			"free_disk_gib", change.figures.FreeDiskGiB, "mode", runnerSeatMode)
	}
	h.recordRunnerSeats(ctx, now, figures, changes)
}

// recordRunnerSeats puts the pass into each repository's record and starts the
// writes that are due: a date that owes a change, and today's date once per
// clock hour. A date has one write at a time and passes are a minute apart.
func (h *HubServer) recordRunnerSeats(ctx context.Context, now time.Time, figures map[string]runnerSeatFigures, changes []runnerSeatChange) {
	st := h.runnerSeats
	date, hour := loopDateOf(now), now.Truncate(time.Hour)
	st.mu.Lock()
	defer st.mu.Unlock()
	for index, repository := range st.settings.repositories {
		record := st.repositories[index]
		if date > record.day.date {
			record.ended = append(record.ended, record.day)
			record.day = &runnerSeatDay{date: date}
		}
		record.ended = slices.DeleteFunc(record.ended, func(day *runnerSeatDay) bool { return day.added == day.written })
		day := record.day
		day.seats = make([]runnerSeatRow, 0, len(day.seats))
		for _, runner := range repository.runners {
			for _, label := range runner.labels {
				key := runnerSeatKey{repository.name, runner.runner, label}
				if _, ok := st.since[key]; !ok {
					st.since[key] = now
				}
				row := runnerSeatRow{Runner: runner.runner, Machine: runner.machine, Label: label,
					Open: st.seats[key].open, Since: st.since[key], Reason: st.seats[key].reason}
				if latest, ok := figures[runner.machine]; ok {
					row.Figures = &latest
				}
				day.seats = append(day.seats, row)
			}
		}
		for _, change := range changes {
			if change.key.repository != repository.name {
				continue
			}
			day.add(runnerSeatChangeRow{Time: now, Runner: change.key.runner, Label: change.key.label,
				Open: change.open, Reason: change.reason, Figures: change.figures})
			day.added++
		}
		for _, past := range record.ended {
			if !past.writing {
				h.startRunnerSeatWriteLocked(ctx, repository.name, record, past, now)
			}
		}
		if !day.writing && (day.added != day.written || !day.writtenHour.Equal(hour)) {
			h.startRunnerSeatWriteLocked(ctx, repository.name, record, day, now)
		}
	}
}

// startRunnerSeatWriteLocked encodes day and writes it on its own goroutine, so
// a slow hk never holds a pass. The caller holds st.mu.
func (h *HubServer) startRunnerSeatWriteLocked(ctx context.Context, repository string, record *runnerSeatRepositoryRecord, day *runnerSeatDay, now time.Time) {
	st := h.runnerSeats
	key := runnerSeatDocKey(repository, day.date)
	body, err := json.Marshal(runnerSeatRecord{V: runnerSeatVersion, Mode: runnerSeatMode, At: now,
		Seats: day.seats, Changes: append([]runnerSeatChangeRow{}, day.changes...), ChangesCut: day.cut})
	if err != nil {
		h.runnerSeatWriteFailedLocked(record, key, err)
		return
	}
	added, hour := day.added, now.Truncate(time.Hour)
	day.writing = true
	go func() {
		err := h.loopsPublish(ctx, key, string(body))
		st.mu.Lock()
		defer st.mu.Unlock()
		day.writing = false
		if err != nil {
			h.runnerSeatWriteFailedLocked(record, key, err)
			return
		}
		record.failing = false
		day.written, day.writtenHour = added, hour
	}()
}

// runnerSeatWriteFailedLocked logs the first failure of a streak; the next pass
// tries again.
func (h *HubServer) runnerSeatWriteFailedLocked(record *runnerSeatRepositoryRecord, key string, err error) {
	if !record.failing {
		h.logger.Warn("ci runner seat record not written; retrying at the next pass", "key", key, "error", err)
	}
	record.failing = true
}

// readRunnerSeats takes each repository's seats from its stored record: today's,
// or yesterday's when there is none. It answers true once every repository has
// an answer; until then no pass runs and the next one tries the rest again.
func (h *HubServer) readRunnerSeats(ctx context.Context, now time.Time) bool {
	st := h.runnerSeats
	all := true
	for index, repository := range st.settings.repositories {
		record := st.repositories[index]
		// day is written only by this goroutine, so no lock is needed to read it.
		if record.day != nil {
			continue
		}
		day := &runnerSeatDay{date: loopDateOf(now)}
		key := runnerSeatDocKey(repository.name, day.date)
		stored, err := h.readRunnerSeatRecord(ctx, key)
		if err == nil && stored != nil {
			day.add(stored.Changes...)
			day.cut += stored.ChangesCut
		} else if err == nil {
			key = runnerSeatDocKey(repository.name, loopDateOf(now.AddDate(0, 0, -1)))
			stored, err = h.readRunnerSeatRecord(ctx, key)
		}
		if err != nil {
			if !st.readFailing {
				h.logger.Warn("ci runner seat record not read; no pass until it is, retrying each minute", "key", key, "error", err)
			}
			st.readFailing = true
			all = false
			continue
		}
		if stored != nil {
			h.restoreRunnerSeats(repository, stored, now)
		}
		st.mu.Lock()
		record.day = day
		st.mu.Unlock()
	}
	if all {
		st.readFailing = false
	}
	return all
}

// restoreRunnerSeats takes open and since of each configured seat from stored.
func (h *HubServer) restoreRunnerSeats(repository runnerSeatRepository, stored *runnerSeatRecord, now time.Time) {
	st := h.runnerSeats
	rows := make(map[runnerSeatKey]runnerSeatRow, len(stored.Seats))
	for _, row := range stored.Seats {
		rows[runnerSeatKey{repository.name, row.Runner, row.Label}] = row
	}
	for _, runner := range repository.runners {
		for _, label := range runner.labels {
			key := runnerSeatKey{repository.name, runner.runner, label}
			row, ok := rows[key]
			if !ok {
				continue
			}
			st.seats[key] = runnerSeat{open: row.Open}
			if !row.Since.IsZero() {
				st.since[key] = row.Since
			}
		}
	}
}

// readRunnerSeatRecord answers the stored record, nil when there is none. A
// body that is not a v 1 record counts as none and is logged once.
func (h *HubServer) readRunnerSeatRecord(ctx context.Context, key string) (*runnerSeatRecord, error) {
	read := h.runnerSeatDocRead
	if read == nil {
		read = readHKDocumentBody
	}
	body, found, err := read(ctx, key)
	if err != nil || !found {
		return nil, err
	}
	var record runnerSeatRecord
	if json.Unmarshal([]byte(body), &record) != nil || record.V != runnerSeatVersion {
		if st := h.runnerSeats; !st.warned[key] {
			st.warned[key] = true
			h.logger.Warn("ci runner seat record is not a v 1 record; reading it as missing", "key", key)
		}
		return nil, nil
	}
	return &record, nil
}
