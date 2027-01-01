package panewire

import (
	"bytes"
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/mgh3326/panewire/internal/fleet"
)

type browserListing struct {
	Machine   string       `json:"machine"`
	At        time.Time    `json:"at"`
	Scope     string       `json:"scope"`
	Rows      []browserRow `json:"rows"`
	WouldQuit int64        `json:"would_quit_rss_bytes"`
}

func (listing *browserListing) add(row browserRow) {
	if row.Verdict == "would_quit" {
		listing.WouldQuit += row.Memory
	}
	listing.Rows = append(listing.Rows, row)
}

// The single observer goroutine owns the write and warning state. See
// docs/browser-cleanup.md for observation and publication intervals.
type browserObserver struct {
	sameShell              func(browserProc) bool
	home                   string
	processes              func(context.Context) (map[int]browserProc, error)
	shells                 func(context.Context) (map[string]int, error)
	ledger                 func() ([]fleet.BrowserJob, error)
	put                    func(context.Context, string, string, string, string) error
	invalid, lastBody      [32]byte
	lastWrite, nextVerdict time.Time
	retry                  bool
}

// An unreadable session configuration is missing pane evidence. Only
// resolveHubSpawnConfig knows which missing file means the default session.
func (client *HubClient) browserSession() (string, error) {
	cfg, _, err := client.resolveHubSpawnConfig()
	if err != nil {
		return "", err
	}
	return cmp.Or(cfg.HERDRSession, hubSpawnDefaultSession), nil
}

func (client *HubClient) runBrowserListing(ctx context.Context) {
	home, err := os.UserHomeDir()
	if err != nil || client.machineID == "" {
		return
	}
	observer := browserObserver{home: home, processes: observeBrowsers, sameShell: systemBrowserSource().sameShell, put: fleet.PutHKDocument}
	observer.shells = func(ctx context.Context) (map[string]int, error) {
		app, err := fleet.New(io.Discard, io.Discard)
		if err != nil {
			return nil, err
		}
		app.HerdrSession, err = client.browserSession()
		if err != nil {
			return nil, err
		}
		return app.BrowserShells(ctx)
	}
	observer.ledger = func() ([]fleet.BrowserJob, error) {
		if client.jobsInboxRoot == "" {
			return nil, errors.New("jobs root missing")
		}
		app := fleet.App{Jobs: filepath.Join(client.jobsInboxRoot, "jobs")}
		return app.BrowserJobs()
	}
	ticker := time.NewTicker(time.Minute)
	defer ticker.Stop()
	for ctx.Err() == nil {
		observer.pass(ctx, client)
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

func (b *browserObserver) setting() (browserConfig, bool) {
	var cfg browserConfig
	data, err := os.ReadFile(filepath.Join(b.home, ".config", "panewire", "browsers.json"))
	if errors.Is(err, os.ErrNotExist) {
		b.invalid = [32]byte{}
		return cfg, false
	}
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.DisallowUnknownFields()
	valid := err == nil && dec.Decode(&cfg) == nil && dec.Decode(new(any)) == io.EOF && (cfg.Scope == "jobs" || cfg.Scope == "headless")
	for _, k := range cfg.Keep {
		if !filepath.IsAbs(k.Profile) || strings.TrimSpace(k.Lane) == "" {
			valid = false
		}
	}
	if !valid {
		digest := sha256.Sum256(data)
		if digest != b.invalid {
			slog.Warn("invalid browser listing setting")
			b.invalid = digest
		}
		return cfg, false
	}
	b.invalid = [32]byte{}
	return cfg, true
}

func (b *browserObserver) pass(ctx context.Context, client *HubClient) {
	cfg, ok := b.setting()
	if !ok {
		b.nextVerdict = time.Time{}
		return
	}
	now := client.nowUTC()
	ctx, cancel := context.WithTimeout(ctx, time.Minute)
	defer cancel()
	var procs map[int]browserProc
	for attempt := 1; ; attempt++ {
		var err error
		procs, err = b.processes(ctx)
		if err == nil {
			break
		}
		if !errors.Is(err, errBrowserChanged) || attempt == 3 || ctx.Err() != nil {
			return
		}
	}
	panes, err := b.shells(ctx)
	if err != nil {
		return
	}
	pass := browserPass{home: b.home, config: cfg, now: now, shells: map[browserID]string{}}
	for pane, pid := range panes {
		shell, ok := procs[pid]
		if !ok || pane == "" || pass.shells[shell.browserID] != "" || !b.sameShell(shell) {
			return
		}
		pass.shells[shell.browserID] = pane
	}
	pass.jobs, err = b.ledger()
	if err != nil {
		return
	}
	roots, live := browserTrees(procs, pass.shells)
	owners, err := client.relayStore().browserOwners(ctx, pass, procs, live)
	if err != nil || pass.now.Before(b.nextVerdict) && !b.retry {
		return
	}
	listing := browserListing{Machine: client.machineID, At: pass.now, Scope: cfg.Scope, Rows: make([]browserRow, 0, len(roots))}
	for _, p := range roots {
		row := pass.judge(p, owners[p.browserID], live[p.browserID])
		listing.add(row)
	}
	b.publish(ctx, listing)
}

func (b *browserObserver) publish(ctx context.Context, listing browserListing) {
	body, err := json.Marshal(listing)
	if err != nil {
		return
	}
	now := listing.At
	listing.At = time.Time{}
	listing.WouldQuit = 0
	for i := range listing.Rows {
		listing.Rows[i].Memory = 0
	}
	stable, err := json.Marshal(listing)
	if err != nil {
		return
	}
	digest := sha256.Sum256(stable)
	if b.retry || digest != b.lastBody || now.Sub(b.lastWrite) >= 24*time.Hour {
		ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
		defer cancel()
		if err := b.put(ctx, "ops/browsers/"+listing.Machine, "note", "", string(body)); err != nil {
			slog.Warn("browser listing write failed")
			b.retry = true
			return
		}
		b.lastBody, b.lastWrite, b.retry = digest, now, false
	}
	// Compare the observation slots so small variations in scan time cannot
	// push the fifth tick to the sixth. Grace uses the exact observation time.
	b.nextVerdict = now.Truncate(time.Minute).Add(5 * time.Minute)
}
