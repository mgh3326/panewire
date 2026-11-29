package panewire

import (
	"bytes"
	"encoding/json"
	"errors"
	"net/http"
	"os"
	"slices"

	"github.com/mgh3326/panewire/internal/parkreason"
)

// The battery spawn switch is the operator's per-machine choice to let a listed
// laptop on battery take spawns (hk 7278, docs/placement.md "Laptop power"). It
// lifts the on_battery refusal and nothing else: power_unknown, the accepting
// override, the memory floor, task slots and the lane cap all still apply. The
// switch is held by the hub and persisted to --battery-spawn-switches, so it
// survives a restart.

// batterySpawnMaxBytes bounds the switch file the loader reads.
const batterySpawnMaxBytes = 4 << 10

// batterySpawnFile is the switch file: the machines whose switch is on. A
// machine that is off is not listed.
type batterySpawnFile struct {
	AllowOnBattery []string `json:"allow_on_battery"`
}

// loadBatterySpawnSwitches reads the machines whose switch is on. An empty path
// or a missing file means every switch is off. A file that cannot be read or
// decoded refuses the hub start, as a bad accepting override file does.
func loadBatterySpawnSwitches(path string) (map[string]bool, error) {
	allowed := make(map[string]bool)
	if path == "" {
		return allowed, nil
	}
	info, err := os.Lstat(path)
	if os.IsNotExist(err) {
		return allowed, nil
	}
	if err != nil || !info.Mode().IsRegular() {
		return nil, errors.New("invalid battery spawn switch file")
	}
	b, err := os.ReadFile(path)
	if err != nil || len(b) > batterySpawnMaxBytes {
		return nil, errors.New("invalid battery spawn switch file")
	}
	var file batterySpawnFile
	decoder := json.NewDecoder(bytes.NewReader(b))
	decoder.DisallowUnknownFields()
	if decoder.Decode(&file) != nil {
		return nil, errors.New("invalid battery spawn switch file")
	}
	for _, machine := range file.AllowOnBattery {
		if !machineIDPattern.MatchString(machine) || machine == hubOperatorMachineID {
			return nil, errors.New("invalid battery spawn switch file")
		}
		allowed[machine] = true
	}
	return allowed, nil
}

// batterySpawnAllowedLocked reports whether a machine's switch is on. The caller
// holds h.mu.
func (h *HubServer) batterySpawnAllowedLocked(machine string) bool {
	return h.batterySpawn[machine]
}

// batterySpawnEncode is the switch file for next: the machines whose switch is
// on, sorted. The write side measures it against batterySpawnMaxBytes, the
// bound the loader enforces, so a change the loader would refuse is never
// written.
func batterySpawnEncode(next map[string]bool) ([]byte, error) {
	machines := []string{}
	for machine, on := range next {
		if on {
			machines = append(machines, machine)
		}
	}
	slices.Sort(machines)
	b, err := json.Marshal(batterySpawnFile{AllowOnBattery: machines})
	if err != nil {
		return nil, err
	}
	return append(b, '\n'), nil
}

// persistBatterySpawnLocked writes the encoded switch file. The caller holds
// h.mu. With no path the switches are held in memory only.
func (h *HubServer) persistBatterySpawnLocked(out []byte) error {
	if h.batterySpawnPath == "" {
		return nil
	}
	return replaceFileAtomically(h.batterySpawnPath, ".battery-spawn-*", out, 0600)
}

// handleBatterySpawn sets one machine's battery spawn switch. The body is
// {"allow": true|false}; unknown fields and a missing allow are refused. Turning
// the switch on wakes the spawns parked for no eligible host, and a change drops
// the cached placement, so the switch applies at once.
func (h *HubServer) handleBatterySpawn(writer http.ResponseWriter, request *http.Request) {
	if !h.authorizeOperator(request) {
		hubUnauthorized(writer)
		return
	}
	machine := request.PathValue("machine")
	var body struct {
		Allow *bool `json:"allow"`
	}
	decoder := json.NewDecoder(http.MaxBytesReader(writer, request.Body, 1024))
	decoder.DisallowUnknownFields()
	if !machineIDPattern.MatchString(machine) || machine == hubOperatorMachineID || decoder.Decode(&body) != nil || body.Allow == nil {
		http.Error(writer, "invalid battery spawn switch", http.StatusBadRequest)
		return
	}
	// The same admission lock as the accepting override: a spawn admitted under
	// the old switch cannot land after this change.
	releaseAdmission, err := h.spawnAdmissions.lock(request.Context(), machine)
	if err != nil {
		http.Error(writer, "battery spawn switch unavailable", http.StatusServiceUnavailable)
		return
	}
	defer releaseAdmission()
	allow := *body.Allow
	h.mu.Lock()
	before := h.batterySpawnAllowedLocked(machine)
	next := make(map[string]bool, len(h.batterySpawn)+1)
	for key, on := range h.batterySpawn {
		next[key] = on
	}
	if allow {
		next[machine] = true
	} else {
		// An off switch is not kept: the file lists only the machines that are on.
		delete(next, machine)
	}
	out, err := batterySpawnEncode(next)
	if err != nil {
		h.mu.Unlock()
		http.Error(writer, "battery spawn switch unavailable", http.StatusInternalServerError)
		return
	}
	// A file the loader would refuse at the next start is never written, so the
	// hub always restarts; the change is refused and nothing is stored.
	if len(out) > batterySpawnMaxBytes {
		h.mu.Unlock()
		http.Error(writer, "battery spawn switch limit reached", http.StatusConflict)
		return
	}
	if err := h.persistBatterySpawnLocked(out); err != nil {
		h.mu.Unlock()
		http.Error(writer, "battery spawn switch unavailable", http.StatusInternalServerError)
		return
	}
	h.batterySpawn = next
	h.placementCache = placementCache{}
	h.mu.Unlock()
	changed := before != allow
	if changed {
		h.logger.Info("battery spawn switch", "machine", machine, "allow_on_battery", allow)
	}
	if changed && allow {
		// A switch turned on clears both a no-eligible-host park and a
		// host_not_accepting(on_battery) park (hk 7319).
		h.noteSpawnWake(spawnParkNoEligibleHost, parkreason.HostNotAcceptingCode(parkreason.OnBattery))
	}
	h.kickSpawnPlacement()
	writeJSON(writer, http.StatusOK, struct {
		MachineID      string `json:"machine_id"`
		AllowOnBattery bool   `json:"allow_on_battery"`
		Changed        bool   `json:"changed"`
	}{machine, allow, changed})
}
