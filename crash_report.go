package panewire

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"runtime/debug"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"
	"unicode/utf8"

	"github.com/getsentry/sentry-go"
	"github.com/mgh3326/panewire/internal/sentrybound"
)

// Crash reports. A fatal panic in any goroutine of the long-running daemon or
// hub is written by the Go runtime to this process's crash file
// (runtime/debug.SetCrashOutput). The next start uploads crash files left by
// processes that are gone to Sentry, then deletes them. Only crashes are
// sent by this reporter: no errors, traces, breadcrumbs, request data or user data.
// The isolated spawn client is documented in hub_spawn_trace.go. Without
// SENTRY_DSN_PANEWIRE nothing is written or sent.

const (
	crashReportDSNEnv = "SENTRY_DSN_PANEWIRE"
	// crashReportMaxPerStart and crashReportDailyBudget sample a crash loop:
	// a start considers at most the newest three crash files, and the host
	// sends at most three reports in any 24 hours (counted in crash/sent
	// across restarts). A launchd/systemd restart loop therefore costs at
	// most ~90 events a month, well inside Sentry's free tier.
	crashReportMaxPerStart = 3
	crashReportDailyBudget = 3
	crashReportMaxBytes    = 16 << 10
	crashReportFlush       = 10 * time.Second
	// crashContextMaxJSON bounds the JSON of one context. Relay cuts a custom
	// context at 8 KiB; the local file is deleted after Sentry's 2xx, so a cut
	// tail is lost for good. The margin covers the context name and framing.
	crashContextMaxJSON = 7 << 10
)

// runWithCrashReporting runs main with this process's crash output armed. It
// disarms only after a normal return: a deferred disarm would run while a
// main-goroutine panic unwinds, and the runtime would then write the
// traceback to stderr only.
func runWithCrashReporting(tool, version string, main func() int) int {
	stop := startCrashReporting(tool, version)
	code := main()
	stop()
	return code
}

// startCrashReporting arms this process's crash file and uploads earlier
// crashes in the background. The returned stop disarms it and removes the
// file when nothing crashed.
func startCrashReporting(tool, version string) (stop func()) {
	dsn := strings.TrimSpace(os.Getenv(crashReportDSNEnv))
	state := panewireStateDir()
	if dsn == "" || state == "" {
		return func() {}
	}
	// The state dir is created 0750 so the events/ grant for alloy works
	// even when crash reporting creates it first; crash/ stays private.
	dir := filepath.Join(state, "crash")
	if os.MkdirAll(state, 0o750) != nil || os.MkdirAll(dir, 0o700) != nil {
		return func() {}
	}
	go reportPendingCrashes(dsn, tool, version, dir, time.Now())
	name := filepath.Join(dir, fmt.Sprintf("crash-%d-%d.log", time.Now().UnixNano(), os.Getpid()))
	file, err := os.OpenFile(name, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return func() {}
	}
	// SetCrashOutput duplicates the descriptor; ours can close at once.
	armed := debug.SetCrashOutput(file, debug.CrashOptions{}) == nil
	_ = file.Close()
	if !armed {
		_ = os.Remove(name)
		return func() {}
	}
	return func() {
		_ = debug.SetCrashOutput(nil, debug.CrashOptions{})
		if info, err := os.Stat(name); err == nil && info.Size() == 0 {
			_ = os.Remove(name)
		}
	}
}

// collectCrashFiles returns the non-empty crash files of processes that are no
// longer running, newest first and at most crashReportMaxPerStart; it deletes
// the older surplus and the empty files of gone processes.
func collectCrashFiles(dir string) []string {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil
	}
	var pending []string
	for _, entry := range entries {
		name := entry.Name()
		pid, ok := crashFilePID(name)
		if !ok || !entry.Type().IsRegular() {
			continue
		}
		path := filepath.Join(dir, name)
		info, err := entry.Info()
		if err != nil || crashProcessAlive(pid) {
			continue
		}
		if info.Size() == 0 {
			_ = os.Remove(path)
			continue
		}
		pending = append(pending, path)
	}
	// Names start with the start time in nanoseconds: sort newest first.
	slices.SortFunc(pending, func(a, b string) int { return strings.Compare(b, a) })
	if len(pending) > crashReportMaxPerStart {
		for _, path := range pending[crashReportMaxPerStart:] {
			_ = os.Remove(path)
		}
		pending = pending[:crashReportMaxPerStart]
	}
	return pending
}

// crashFilePID parses crash-<nanos>-<pid>.log.
func crashFilePID(name string) (int, bool) {
	rest, ok := strings.CutPrefix(name, "crash-")
	if !ok {
		return 0, false
	}
	rest, ok = strings.CutSuffix(rest, ".log")
	if !ok {
		return 0, false
	}
	_, pidText, ok := strings.Cut(rest, "-")
	pid, err := strconv.Atoi(pidText)
	return pid, ok && err == nil && pid > 0
}

func crashProcessAlive(pid int) bool {
	if pid == os.Getpid() {
		return true
	}
	err := syscall.Kill(pid, 0)
	return err == nil || errors.Is(err, syscall.EPERM)
}

// reportPendingCrashes sends what the daily budget allows and drops the rest.
// Only reports Sentry accepted consume the budget, so an outage leaves the
// unsent files for the next start instead of spending the day's budget. The
// daemon and the hub share crash/, so collection, the budget check, the
// upload and the send log run under one exclusive lock.
func reportPendingCrashes(dsn, tool, version, dir string, now time.Time) {
	unlock, ok := lockCrashDir(dir)
	if !ok {
		return
	}
	defer unlock()
	pending := collectCrashFiles(dir)
	allowed := min(len(pending), crashBudgetLeft(dir, now))
	for _, path := range pending[allowed:] {
		_ = os.Remove(path)
	}
	// Fail closed: a send log that cannot be written could not enforce the
	// daily cap, so nothing is sent until it can.
	if allowed == 0 || writeCrashSendLog(dir, crashSendLog(dir, now)) != nil {
		return
	}
	sent, _ := uploadCrashReports(dsn, tool, version, pending[:allowed])
	_ = recordCrashSends(dir, now, sent)
}

// lockCrashDir takes an exclusive lock on crash/lock, waiting for the other
// process (daemon or hub) when it holds it.
func lockCrashDir(dir string) (unlock func(), ok bool) {
	file, err := os.OpenFile(filepath.Join(dir, "lock"), os.O_RDWR|os.O_CREATE, 0o600)
	if err != nil {
		return nil, false
	}
	if err := syscall.Flock(int(file.Fd()), syscall.LOCK_EX); err != nil {
		_ = file.Close()
		return nil, false
	}
	return func() {
		_ = syscall.Flock(int(file.Fd()), syscall.LOCK_UN)
		_ = file.Close()
	}, true
}

// crashSendLog reads <dir>/sent: one unix second per accepted report, kept
// for the last 24 hours.
func crashSendLog(dir string, now time.Time) []string {
	var kept []string
	if raw, err := os.ReadFile(filepath.Join(dir, "sent")); err == nil {
		for _, field := range strings.Fields(string(raw)) {
			sec, err := strconv.ParseInt(field, 10, 64)
			if err == nil && now.Sub(time.Unix(sec, 0)) < 24*time.Hour {
				kept = append(kept, field)
			}
		}
	}
	return kept
}

// crashBudgetLeft is how many more reports this host may send at now.
func crashBudgetLeft(dir string, now time.Time) int {
	return max(0, crashReportDailyBudget-len(crashSendLog(dir, now)))
}

// recordCrashSends appends n accepted reports at now to the send log.
func recordCrashSends(dir string, now time.Time, n int) error {
	kept := crashSendLog(dir, now)
	for range n {
		kept = append(kept, strconv.FormatInt(now.Unix(), 10))
	}
	return writeCrashSendLog(dir, kept)
}

func writeCrashSendLog(dir string, kept []string) error {
	return replaceFileAtomically(filepath.Join(dir, "sent"), ".sent-*", []byte(strings.Join(kept, "\n")+"\n"), 0o600)
}

// uploadCrashReports sends one Sentry event per crash file and deletes a file
// only after Sentry answered its event with a 2xx; a rejected or failed
// delivery keeps the file for the next start.
func uploadCrashReports(dsn, tool, version string, paths []string) (sent int, err error) {
	delivery := &crashDelivery{base: http.DefaultTransport}
	client, err := sentry.NewClient(sentry.ClientOptions{
		Dsn:              dsn,
		Release:          tool + "@" + version,
		Environment:      "fleet",
		SampleRate:       1.0,
		EnableTracing:    false,
		TracesSampleRate: 0,
		SendDefaultPII:   false,
		ServerName:       fleetEventCode(fleetEventHost()),
		HTTPTransport:    delivery,
		BeforeSend:       sentrybound.ScrubEvent,
		// The legacy transport: the telemetry buffer is the default since
		// sentry-go 0.46, and the answer count below was built on this one.
		DisableTelemetryBuffer: true,
		// Client reports would add client_report items the crash path never
		// sent before sentry-go 0.50.
		DisableClientReports: true,
	})
	if err != nil {
		return 0, err
	}
	var failed error
	for _, path := range paths {
		event := crashReportEvent(tool, path)
		if event == nil {
			continue
		}
		client.CaptureEvent(event, nil, sentry.NewScope())
		if !client.Flush(crashReportFlush) {
			// A late answer could otherwise be credited to the next file:
			// stop, and leave this and the rest for the next start.
			failed = errors.New("crash report delivery timed out")
			break
		}
		if accepted, rejected := delivery.take(); accepted == 0 || rejected > 0 {
			failed = errors.New("sentry did not accept a crash report")
			continue
		}
		_ = os.Remove(path)
		sent++
	}
	return sent, failed
}

// crashDelivery records Sentry's HTTP answers: sentry-go's Flush reports a
// drained queue, not an accepted event.
type crashDelivery struct {
	base               http.RoundTripper
	mu                 sync.Mutex
	accepted, rejected int
}

func (d *crashDelivery) RoundTrip(request *http.Request) (*http.Response, error) {
	response, err := d.base.RoundTrip(request)
	d.mu.Lock()
	defer d.mu.Unlock()
	if err != nil || response.StatusCode < 200 || response.StatusCode > 299 {
		d.rejected++
	} else {
		d.accepted++
	}
	return response, err
}

// take returns and resets the counts since the last take.
func (d *crashDelivery) take() (accepted, rejected int) {
	d.mu.Lock()
	defer d.mu.Unlock()
	accepted, rejected = d.accepted, d.rejected
	d.accepted, d.rejected = 0, 0
	return accepted, rejected
}

// crashReportEvent builds the event for one crash file: the panic line as the
// exception value and the redacted, bounded traceback as contexts, one
// context per part (crashTracebackParts).
func crashReportEvent(tool, path string) *sentry.Event {
	raw, err := os.ReadFile(path)
	if err != nil || len(raw) == 0 {
		return nil
	}
	text := crashReportScrub(string(raw))
	first, _, _ := strings.Cut(strings.TrimSpace(text), "\n")
	event := sentry.NewEvent()
	event.Level = sentry.LevelFatal
	event.Message = utf8PrefixWithin(first, 200)
	event.Exception = []sentry.Exception{{Type: "fatal", Value: event.Message}}
	event.Tags = map[string]string{"tool": tool}
	event.Contexts = map[string]sentry.Context{}
	for i, part := range crashTracebackParts(utf8PrefixWithin(text, crashReportMaxBytes)) {
		event.Contexts[crashContextName(i)] = sentry.Context{"traceback": part}
	}
	if info, err := os.Stat(path); err == nil {
		event.Timestamp = info.ModTime().UTC()
	}
	return event
}

// crashTracebackParts cuts text into parts whose JSON strings each fit in
// crashContextMaxJSON, on UTF-8 boundaries, so that the parts concatenate to
// text. A quote or a control byte takes more JSON bytes than it has, and the
// cut counts JSON bytes, not text bytes.
func crashTracebackParts(text string) []string {
	var parts []string
	for text != "" {
		size, taken := 2, 0 // the JSON quotes
		for taken < len(text) {
			r, width := utf8.DecodeRuneInString(text[taken:])
			encoded, err := json.Marshal(string(r))
			if err != nil || size+len(encoded)-2 > crashContextMaxJSON {
				break
			}
			size += len(encoded) - 2
			taken += width
		}
		parts = append(parts, utf8PrefixWithin(text, taken))
		text = utf8SuffixWithin(text, len(text)-taken)
	}
	return parts
}

// crashContextName is the context that holds part i of the traceback: the
// first is "crash", as in a single-context report, and the rest crash_2, ...
func crashContextName(i int) string {
	if i == 0 {
		return "crash"
	}
	return "crash_" + strconv.Itoa(i+1)
}

// crashReportScrub redacts credentials and replaces the home directory, which
// names the operator's account, in a traceback.
func crashReportScrub(text string) string {
	if home, err := os.UserHomeDir(); err == nil && len(home) > 1 {
		text = strings.ReplaceAll(text, home, "~")
	}
	return fleetEventRedact(text)
}
