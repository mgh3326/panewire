package panewire

import (
	"cmp"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"math"
	"os"
	"regexp"
	"slices"
	"strings"
	"time"
)

// The CI runner seat decision (docs/runner-seats.md): the settings file, the
// figures of a machine and the rule. The pass loop and the record are in
// runner_seats_record.go. Everything here only decides; no label is written.

const (
	runnerSeatMode             = "dry-run"
	runnerSeatSettingsMaxBytes = 1 << 20
	// runnerSeatHold is how many passes in a row must give the same answer.
	runnerSeatHold = 3
	// A heartbeat or a disk reading older than these is not used.
	runnerSeatHeartbeatMaxAge = 2 * time.Minute
	runnerSeatDiskMaxAge      = 5 * time.Minute
)

// Reasons a pass gives a seat. A close names each condition that holds, joined
// by commas.
const (
	runnerSeatReasonNoFigures = "no_figures"
	runnerSeatReasonKeep      = "keep"
	runnerSeatReasonLoad      = "load"
	runnerSeatReasonSwap      = "swap"
	runnerSeatReasonDisk      = "disk"
	runnerSeatReasonRecovered = "recovered"
	runnerSeatReasonFloor     = "floor"
)

type runnerSeatSettings struct {
	repositories []runnerSeatRepository
}

type runnerSeatRepository struct {
	name    string // owner/name
	runners []runnerSeatRunner
}

type runnerSeatRunner struct {
	runner, machine string
	labels          []string
	limits          runnerSeatLimits
}

type runnerSeatLimits struct {
	closeLoad, closeSwap, closeSwapLoad, closeDisk float64
	openLoad, openSwap, openDisk                   float64
}

func defaultRunnerSeatLimits() runnerSeatLimits {
	return runnerSeatLimits{
		closeLoad: 3.0, closeSwap: 90, closeSwapLoad: 1.5, closeDisk: 15,
		openLoad: 1.5, openSwap: 90, openDisk: 20,
	}
}

var runnerSeatRepositoryPattern = regexp.MustCompile(`^[A-Za-z0-9._-]{1,100}/[A-Za-z0-9._-]{1,100}$`)

// loadRunnerSeatSettings reads the --ci-runner-seats file. The error names the
// first fault.
func loadRunnerSeatSettings(path string) (*runnerSeatSettings, error) {
	// A pipe or a device would block the hub start.
	info, err := os.Stat(path)
	if err != nil {
		return nil, err
	}
	if !info.Mode().IsRegular() {
		return nil, errors.New("the settings file is not a regular file")
	}
	file, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer file.Close()
	raw, err := io.ReadAll(io.LimitReader(file, runnerSeatSettingsMaxBytes+1))
	if err != nil {
		return nil, err
	}
	if len(raw) > runnerSeatSettingsMaxBytes {
		return nil, errors.New("the settings file is over 1 MiB")
	}
	return parseRunnerSeatSettings(raw)
}

// runnerSeatObject decodes an object whose names are all in known. The match is
// exact: encoding/json would accept another letter case.
func runnerSeatObject(raw json.RawMessage, known ...string) (map[string]json.RawMessage, error) {
	var fields map[string]json.RawMessage
	if json.Unmarshal(raw, &fields) != nil || fields == nil {
		return nil, errors.New("not an object")
	}
	for _, name := range slices.Sorted(maps.Keys(fields)) {
		if !slices.Contains(known, name) {
			return nil, fmt.Errorf("unknown key %q", name)
		}
	}
	return fields, nil
}

func parseRunnerSeatSettings(raw []byte) (*runnerSeatSettings, error) {
	if !json.Valid(raw) {
		return nil, errors.New("the settings file is not JSON")
	}
	fields, err := runnerSeatObject(raw, "v", "mode", "repositories")
	if err != nil {
		return nil, err
	}
	var version int
	if json.Unmarshal(fields["v"], &version) != nil || version != 1 {
		return nil, errors.New("v is not 1")
	}
	var mode string
	if json.Unmarshal(fields["mode"], &mode) != nil || mode != runnerSeatMode {
		return nil, errors.New(`mode is not "dry-run"`)
	}
	var repositories []json.RawMessage
	if json.Unmarshal(fields["repositories"], &repositories) != nil || repositories == nil {
		return nil, errors.New("repositories is not a list")
	}
	settings := &runnerSeatSettings{}
	// Keyed by the record's name: GitHub ignores letter case, and two
	// repositories must not write one document.
	seen := make(map[string]bool)
	for index, entry := range repositories {
		repository, err := parseRunnerSeatRepository(entry)
		if err != nil {
			return nil, fmt.Errorf("repositories[%d]: %w", index, err)
		}
		slug := strings.ToLower(runnerSeatSlug(repository.name))
		if seen[slug] {
			return nil, fmt.Errorf("repositories[%d]: repository %q is listed twice", index, repository.name)
		}
		seen[slug] = true
		settings.repositories = append(settings.repositories, repository)
	}
	return settings, nil
}

func parseRunnerSeatRepository(raw json.RawMessage) (runnerSeatRepository, error) {
	var repository runnerSeatRepository
	fields, err := runnerSeatObject(raw, "repository", "never_touch", "runners")
	if err != nil {
		return repository, err
	}
	if json.Unmarshal(fields["repository"], &repository.name) != nil || !runnerSeatRepositoryPattern.MatchString(repository.name) {
		return repository, fmt.Errorf("repository %q is not owner/name", repository.name)
	}
	if owner, name, _ := strings.Cut(repository.name, "/"); owner == "." || owner == ".." || name == "." || name == ".." {
		return repository, fmt.Errorf("repository %q is not owner/name", repository.name)
	}
	var neverTouch []string
	if value, ok := fields["never_touch"]; ok && json.Unmarshal(value, &neverTouch) != nil {
		return repository, errors.New("never_touch is not a list of names")
	}
	if slices.Contains(neverTouch, "") {
		return repository, errors.New("never_touch has an empty runner")
	}
	var runners []json.RawMessage
	if json.Unmarshal(fields["runners"], &runners) != nil || len(runners) == 0 {
		return repository, errors.New("runners is empty or not a list")
	}
	listed := make(map[string]bool)
	for index, entry := range runners {
		runner, err := parseRunnerSeatRunner(entry)
		if err != nil {
			return repository, fmt.Errorf("runners[%d]: %w", index, err)
		}
		if listed[runner.runner] {
			return repository, fmt.Errorf("runners[%d]: runner %q is listed twice", index, runner.runner)
		}
		if slices.Contains(neverTouch, runner.runner) {
			return repository, fmt.Errorf("runners[%d]: runner %q is also in never_touch", index, runner.runner)
		}
		listed[runner.runner] = true
		repository.runners = append(repository.runners, runner)
	}
	return repository, nil
}

func parseRunnerSeatRunner(raw json.RawMessage) (runnerSeatRunner, error) {
	runner := runnerSeatRunner{limits: defaultRunnerSeatLimits()}
	fields, err := runnerSeatObject(raw, "runner", "machine", "labels", "limits")
	if err != nil {
		return runner, err
	}
	if json.Unmarshal(fields["runner"], &runner.runner) != nil || runner.runner == "" {
		return runner, errors.New("runner is empty")
	}
	if json.Unmarshal(fields["machine"], &runner.machine) != nil || runner.machine == "" {
		return runner, errors.New("machine is empty")
	}
	if json.Unmarshal(fields["labels"], &runner.labels) != nil || len(runner.labels) == 0 {
		return runner, errors.New("labels is empty or not a list")
	}
	for index, label := range runner.labels {
		if label == "" {
			return runner, errors.New("labels has an empty label")
		}
		if slices.Contains(runner.labels[:index], label) {
			return runner, fmt.Errorf("label %q is repeated", label)
		}
	}
	if value, ok := fields["limits"]; ok {
		if err := parseRunnerSeatLimits(value, &runner.limits); err != nil {
			return runner, fmt.Errorf("limits: %w", err)
		}
	}
	return runner, nil
}

// parseRunnerSeatLimits replaces the defaults in limits with the keys raw has.
func parseRunnerSeatLimits(raw json.RawMessage, limits *runnerSeatLimits) error {
	targets := map[string]*float64{
		"close_load_per_core_above":      &limits.closeLoad,
		"close_swap_pct_above":           &limits.closeSwap,
		"close_swap_load_per_core_above": &limits.closeSwapLoad,
		"close_free_disk_gib_below":      &limits.closeDisk,
		"open_load_per_core_below":       &limits.openLoad,
		"open_swap_pct_at_most":          &limits.openSwap,
		"open_free_disk_gib_above":       &limits.openDisk,
	}
	fields, err := runnerSeatObject(raw, slices.Collect(maps.Keys(targets))...)
	if err != nil {
		return err
	}
	for _, name := range slices.Sorted(maps.Keys(fields)) {
		// A number too large for a float64 fails to decode, so a decoded one
		// is finite.
		if isJSONNull(fields[name]) || json.Unmarshal(fields[name], targets[name]) != nil {
			return fmt.Errorf("%s is not a finite number", name)
		}
		if *targets[name] < 0 {
			return fmt.Errorf("%s is negative", name)
		}
	}
	return nil
}

// runnerSeatSlug is a repository's part of its record key.
func runnerSeatSlug(repository string) string { return strings.Replace(repository, "/", "--", 1) }

type runnerSeatFigures struct {
	LoadPerCore float64 `json:"load_per_core"`
	SwapPct     float64 `json:"swap_pct"`
	FreeDiskGiB float64 `json:"free_disk_gib"`
}

// runnerSeatFiguresOf computes a node's figures. ok is false when any of the
// three cannot be computed from a fresh report of a connected node.
func runnerSeatFiguresOf(record *hubNodeRecord, now time.Time) (runnerSeatFigures, bool) {
	load, memory, disk := record.hostLoad, record.hostMemory, record.hostDisk
	if record.state != "connected" || now.Sub(record.lastHeartbeat) > runnerSeatHeartbeatMaxAge ||
		load == nil || load.NCPU == nil ||
		memory == nil || memory.SwapUsedMB == nil || memory.SwapTotalMB == nil ||
		disk == nil || now.Sub(record.hostDiskAt) > runnerSeatDiskMaxAge {
		return runnerSeatFigures{}, false
	}
	figures := runnerSeatFigures{
		LoadPerCore: load.Load5 / float64(*load.NCPU),
		FreeDiskGiB: float64(disk.FreeBytes) / float64(hostDiskGiB),
	}
	if total := *memory.SwapTotalMB; total > 0 {
		// Multiplied first, so a whole percentage comes out exact and a limit
		// compares as written.
		figures.SwapPct = *memory.SwapUsedMB * 100 / total
	}
	return figures, !math.IsInf(figures.SwapPct, 0)
}

// runnerSeatFiguresByMachine copies the usable figures of every machine.
func (h *HubServer) runnerSeatFiguresByMachine(now time.Time) map[string]runnerSeatFigures {
	h.mu.Lock()
	defer h.mu.Unlock()
	figures := make(map[string]runnerSeatFigures, len(h.nodes))
	for machine, record := range h.nodes {
		if usable, ok := runnerSeatFiguresOf(record, now); ok {
			figures[machine] = usable
		}
	}
	return figures
}

type runnerSeatKey struct{ repository, runner, label string }

type runnerSeatAnswer int

const (
	runnerSeatKeep runnerSeatAnswer = iota
	runnerSeatClose
	runnerSeatOpen
)

// runnerSeat is one runner and label.
type runnerSeat struct {
	open bool
	// reason is the last pass's answer.
	reason string
	// want and run are the hold: the close or open that the last run passes
	// answered.
	want runnerSeatAnswer
	run  int
}

type runnerSeatChange struct {
	key     runnerSeatKey
	open    bool
	reason  string
	figures runnerSeatFigures
}

// runnerSeatAnswerFor is the table's rows 2 to 4 for usable figures.
func runnerSeatAnswerFor(open bool, f runnerSeatFigures, limits runnerSeatLimits) (runnerSeatAnswer, string) {
	if open {
		var reasons []string
		if f.LoadPerCore > limits.closeLoad {
			reasons = append(reasons, runnerSeatReasonLoad)
		}
		if f.SwapPct > limits.closeSwap && f.LoadPerCore > limits.closeSwapLoad {
			reasons = append(reasons, runnerSeatReasonSwap)
		}
		if f.FreeDiskGiB < limits.closeDisk {
			reasons = append(reasons, runnerSeatReasonDisk)
		}
		if len(reasons) > 0 {
			return runnerSeatClose, strings.Join(reasons, ",")
		}
	} else if f.LoadPerCore < limits.openLoad && f.SwapPct <= limits.openSwap && f.FreeDiskGiB > limits.openDisk {
		return runnerSeatOpen, runnerSeatReasonRecovered
	}
	return runnerSeatKeep, runnerSeatReasonKeep
}

// decideRunnerSeats is one pass of the rule. figures has the usable machines
// only, and a seat that seats lacks starts open. It returns the new state of
// every configured seat and the changes that take effect, without touching
// seats.
func decideRunnerSeats(settings *runnerSeatSettings, figures map[string]runnerSeatFigures, seats map[runnerSeatKey]runnerSeat) (map[runnerSeatKey]runnerSeat, []runnerSeatChange) {
	type pending struct {
		key     runnerSeatKey
		seat    runnerSeat
		figures runnerSeatFigures
		usable  bool
		effect  bool
	}
	next := make(map[runnerSeatKey]runnerSeat, len(seats))
	var changes []runnerSeatChange
	for _, repository := range settings.repositories {
		var all []*pending
		byLabel := make(map[string][]*pending)
		for _, runner := range repository.runners {
			f, usable := figures[runner.machine]
			for _, label := range runner.labels {
				p := &pending{key: runnerSeatKey{repository.name, runner.runner, label}, figures: f, usable: usable}
				seat, known := seats[p.key]
				if !known {
					seat = runnerSeat{open: true}
				}
				answer, reason := runnerSeatKeep, runnerSeatReasonNoFigures
				if usable {
					answer, reason = runnerSeatAnswerFor(seat.open, f, runner.limits)
				}
				switch {
				case answer == runnerSeatKeep:
					seat.run = 0
				case answer == seat.want:
					seat.run = min(seat.run+1, runnerSeatHold)
				default:
					seat.run = 1
				}
				seat.want, seat.reason = answer, reason
				p.seat, p.effect = seat, seat.run >= runnerSeatHold
				all = append(all, p)
				byLabel[label] = append(byLabel[label], p)
			}
		}
		// The floor: one seat with usable figures of each label stays open.
		for _, group := range byLabel {
			var usable, open []*pending
			stays := false
			for _, p := range group {
				if !p.usable {
					continue
				}
				usable = append(usable, p)
				if p.seat.open {
					open = append(open, p)
				}
				if p.effect && p.seat.want == runnerSeatOpen || !p.effect && p.seat.open {
					stays = true
				}
			}
			if stays || len(usable) == 0 {
				continue
			}
			if len(open) == 0 {
				open = usable
			}
			lowest := slices.MinFunc(open, func(a, b *pending) int {
				return cmp.Or(
					cmp.Compare(a.figures.LoadPerCore, b.figures.LoadPerCore),
					cmp.Compare(a.figures.SwapPct, b.figures.SwapPct),
					cmp.Compare(b.figures.FreeDiskGiB, a.figures.FreeDiskGiB),
					strings.Compare(a.key.runner, b.key.runner),
				)
			})
			// An open seat is not closed, and its hold is kept so it closes in
			// the first pass the floor allows. A closed one opens at once.
			lowest.seat.reason = runnerSeatReasonFloor
			lowest.effect = !lowest.seat.open
			if lowest.effect {
				lowest.seat.want = runnerSeatOpen
			}
		}
		for _, p := range all {
			if p.effect {
				p.seat.open = p.seat.want == runnerSeatOpen
				p.seat.want, p.seat.run = runnerSeatKeep, 0
				changes = append(changes, runnerSeatChange{key: p.key, open: p.seat.open, reason: p.seat.reason, figures: p.figures})
			}
			next[p.key] = p.seat
		}
	}
	return next, changes
}
