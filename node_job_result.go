package panewire

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"time"
	"unicode/utf8"

	"github.com/coder/websocket"
	"github.com/mgh3326/panewire/internal/fleet"
)

const nodeCommandJobResult = "job.result"
const nodeJobFindingsLimit = 24 << 10
const nodeJobLastLineLimit = 256

type nodeJobResultArgs struct {
	Job string `json:"job"`
}
type nodeJobReport struct {
	Present  bool   `json:"present"`
	Bytes    int64  `json:"bytes"`
	SHA256   string `json:"sha256"`
	LastLine string `json:"last_line"`
}
type nodeJobResult struct {
	Found bool `json:"found"`
	// Attempt is the current ledger attempt token, used as a stable stop
	// identity when pane.close_status cannot provide it.
	Attempt       string          `json:"attempt,omitempty"`
	Findings      json.RawMessage `json:"findings"`
	FindingsError string          `json:"findings_error"`
	Report        nodeJobReport   `json:"report"`
	Completed     bool            `json:"completed"`
	// ActivityEvents counts ledger events that are not spawn bookkeeping
	// (see nodeJobBookkeepingEvent). A nil value is a node that predates the
	// field: the caller reads it as unknown, never as zero.
	ActivityEvents *int `json:"activity_events,omitempty"`
	// QuotaResumes counts the quota-stop resumes this node recorded for the job
	// (quota_stop_decisions, attempted=1). It is set whether or not the job
	// directory exists; nil is a node that predates the field, or one whose
	// record could not be read. The hub reads unknown as one resume taken
	// (hub_pool_handover.go nodeResumes), so it hands over rather than waits.
	QuotaResumes *int `json:"quota_resumes,omitempty"`
	// TerminalEvent is the kind of the job's newest terminal ledger event
	// (nodeJobTerminalEvent), or "" when the ledger holds none. Nil is a
	// ledger that could not be read, or a node that predates the field: the
	// caller falls back to completed, never reads it as "".
	TerminalEvent *string `json:"terminal_event,omitempty"`
}

// nodeJobTerminal reads the job's terminal event through the shared ledger
// reader. A missing events/ holds no terminal event.
func nodeJobTerminal(job *os.Root) (string, error) {
	events, err := readNodeJobLedgerEvents(job)
	if errors.Is(err, os.ErrNotExist) {
		return "", nil
	}
	if err != nil {
		return "", err
	}
	terminal := ""
	for _, event := range events {
		if nodeJobTerminalEvent(event.kind) {
			terminal = event.kind
		}
	}
	return terminal, nil
}

// nodeJobBookkeepingEvent reports whether an events/NNNNN-<kind>.json file
// name is something the spawner or the quota gate writes around a claim. A
// file of any other kind, or a name that does not parse, counts as activity,
// so an unfamiliar record keeps a pane from being released as unworked.
// job.pane_opened and job.brief_submitting (hk 9755) are the spawner's own
// records around the launch, written before anything can run in the pane,
// exactly the class job.brief_sent already is: without them here every spawn
// new enough to write them would read as worked and the unworked release
// could never fire.
func nodeJobBookkeepingEvent(name string) bool {
	// The ledger names a file by pad5(seq): exactly five digits, a hyphen, a
	// kind. Any other shape was not written by it and counts as activity.
	if len(name) < len("00000-x.json") || name[5] != '-' {
		return false
	}
	for _, digit := range []byte(name[:5]) {
		if digit < '0' || digit > '9' {
			return false
		}
	}
	kind, ok := strings.CutSuffix(name[6:], ".json")
	if !ok || kind == "" {
		return false
	}
	switch kind {
	case "job.claim", "job.reclaim", "job.placement", "job.task_link", "job.duplicate_override",
		"job.spawn_retryable", "job.spawn_aborted", "job.record_failed", "job.cleanup_pending", "job.cleanup_refused", "job.brief_sent",
		"job.pane_opened", "job.brief_submitting":
		return true
	}
	// The node's own notes, such as that it told the owner of a pane left
	// without use.
	return fleet.NodeNoteKind(kind) || strings.HasPrefix(kind, "lease.") || strings.HasPrefix(kind, "quota_pool.")
}

// openNodeResultFile rejects links and special files, and never blocks on a FIFO
// substituted between the check and open. Root confines even a raced symlink.
func openNodeResultFile(root *os.Root, name string) (*os.File, error) {
	info, err := root.Lstat(name)
	if err != nil {
		return nil, err
	}
	if !info.Mode().IsRegular() {
		return nil, os.ErrNotExist
	}
	f, err := root.OpenFile(name, os.O_RDONLY|syscall.O_NONBLOCK, 0)
	if err != nil {
		return nil, err
	}
	info, err = f.Stat()
	if err != nil || !info.Mode().IsRegular() {
		f.Close()
		return nil, os.ErrNotExist
	}
	return f, nil
}

func validNodeFindings(data []byte) string {
	if !utf8.Valid(data) || !json.Valid(data) {
		return "not_json"
	}
	var object map[string]json.RawMessage
	if json.Unmarshal(data, &object) != nil || object == nil {
		return "schema"
	}
	var findings []json.RawMessage
	raw, ok := object["findings"]
	if !ok || json.Unmarshal(raw, &findings) != nil || findings == nil {
		return "schema"
	}
	return ""
}

func (client *HubClient) nodeJobResult(args nodeJobResultArgs) (any, string) {
	root, _, found, err := client.openNodeJobDir(args.Job)
	if errors.Is(err, errNodeJobsRootUnset) {
		return nil, "jobs_root_unset"
	}
	if err != nil {
		return nil, "result_failed"
	}
	result := nodeJobResult{Found: found}
	if count, err := client.quotaResumeCount(args.Job); err == nil {
		result.QuotaResumes = &count
	}
	if !found {
		return result, ""
	}
	defer root.Close()
	f, err := openNodeResultFile(root, "findings.json")
	if errors.Is(err, os.ErrNotExist) {
		result.FindingsError = "missing"
	} else if err != nil {
		return nil, "result_failed"
	} else {
		data, readErr := io.ReadAll(io.LimitReader(f, nodeJobFindingsLimit+1))
		f.Close()
		if readErr != nil {
			return nil, "result_failed"
		}
		if len(data) > nodeJobFindingsLimit {
			result.FindingsError = "too_large"
		} else if reason := validNodeFindings(data); reason != "" {
			result.FindingsError = reason
		} else {
			result.Findings = data
		}
	}
	// The ledger is read before the report file: a report the fleet deleted
	// after the pin (hk 3685) is still posted, and the completion receipt names
	// its bytes.
	var completedSHA string
	events, err := root.OpenRoot("events")
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return nil, "result_failed"
	}
	if err == nil {
		defer events.Close()
		dir, err := events.Open(".")
		if err != nil {
			return nil, "result_failed"
		}
		entries, err := dir.ReadDir(-1)
		dir.Close()
		if err != nil {
			return nil, "result_failed"
		}
		activity := 0
		for _, entry := range entries {
			if !entry.Type().IsRegular() || !nodeJobBookkeepingEvent(entry.Name()) {
				activity++
			}
		}
		result.ActivityEvents = &activity
		for _, entry := range entries {
			if !strings.HasSuffix(entry.Name(), "-job.completed.json") {
				continue
			}
			f, err := openNodeResultFile(events, entry.Name())
			if err != nil {
				continue
			}
			data, err := io.ReadAll(io.LimitReader(f, 1<<20))
			f.Close()
			if err != nil {
				return nil, "result_failed"
			}
			var event struct {
				Kind    string `json:"kind"`
				Type    string `json:"type"`
				Payload struct {
					Document     string `json:"document"`
					Report       string `json:"report"`
					ReportSHA256 string `json:"report_sha256"`
				} `json:"payload"`
			}
			if json.Unmarshal(data, &event) != nil || (event.Kind != "job.completed" && event.Type != "job.completed") {
				continue
			}
			result.Completed = true
			// The entries are in ledger order, so the last completion wins: a
			// later round's report is the job's current one. Only a completion
			// of this directory's report.md names the bytes this field answers
			// for; another round's report is not this file.
			if event.Payload.Document != "" && event.Payload.ReportSHA256 != "" && filepath.Base(event.Payload.Report) == "report.md" {
				completedSHA = event.Payload.ReportSHA256
			}
		}
	}
	if result.ActivityEvents == nil {
		// No events directory: the ledger holds nothing after the claim.
		zero := 0
		result.ActivityEvents = &zero
	}
	f, err = openNodeResultFile(root, "report.md")
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return nil, "result_failed"
	}
	if err == nil {
		hash := sha256.New()
		var line, previous []byte
		var size int64
		buf := make([]byte, 32<<10)
		for {
			n, readErr := f.Read(buf)
			if n > 0 {
				chunk := buf[:n]
				size += int64(n)
				hash.Write(chunk)
				for _, b := range chunk {
					if b == '\n' {
						previous = append(previous[:0], line...)
						line = line[:0]
					} else if len(line) < nodeJobLastLineLimit+4 {
						line = append(line, b)
					}
				}
			}
			if readErr == io.EOF {
				break
			}
			if readErr != nil {
				f.Close()
				return nil, "result_failed"
			}
		}
		f.Close()
		if len(line) == 0 {
			line = previous
		}
		result.Report = nodeJobReport{true, size, hex.EncodeToString(hash.Sum(nil)), utf8PrefixWithin(strings.ToValidUTF8(string(line), "�"), nodeJobLastLineLimit)}
	} else if completedSHA != "" {
		// The report's bytes are in hk under the pinned key: the sha256 the
		// completion recorded is its identity. The byte count and last line
		// were facts of the local file and go with it.
		result.Report = nodeJobReport{Present: true, SHA256: completedSHA}
	}
	if terminal, err := nodeJobTerminal(root); err == nil {
		result.TerminalEvent = &terminal
	}
	if attempt, _ := currentAttempt(root); attempt != "" {
		result.Attempt = attempt
	}
	return result, ""
}

func validNodeJobResult(r nodeJobResult) bool {
	if isJSONNull(r.Findings) {
		r.Findings = nil
	}
	if r.Attempt != "" && !validNodeAttemptToken(r.Attempt) {
		return false
	}
	if r.QuotaResumes != nil && *r.QuotaResumes < 0 {
		return false
	}
	if r.TerminalEvent != nil && *r.TerminalEvent != "" && !nodeJobTerminalEvent(*r.TerminalEvent) {
		return false
	}
	if !r.Found {
		return r.Attempt == "" && r.Findings == nil && r.FindingsError == "" && r.Report == (nodeJobReport{}) && !r.Completed && r.TerminalEvent == nil
	}
	if r.Findings != nil {
		if len(r.Findings) > nodeJobFindingsLimit || validNodeFindings(r.Findings) != "" || r.FindingsError != "" {
			return false
		}
	} else {
		switch r.FindingsError {
		case "missing", "too_large", "not_json", "schema":
		default:
			return false
		}
	}
	if r.ActivityEvents != nil && *r.ActivityEvents < 0 {
		return false
	}
	return r.Report.Bytes >= 0 && len(r.Report.LastLine) <= nodeJobLastLineLimit && (r.Report.Present || r.Report == (nodeJobReport{}))
}

func marshalNodeCommandJSON(value any) ([]byte, error) {
	var b bytes.Buffer
	encoder := json.NewEncoder(&b)
	encoder.SetEscapeHTML(false)
	err := encoder.Encode(value)
	data := bytes.TrimSuffix(b.Bytes(), []byte("\n"))
	// U+2028 and U+2029 are valid JSON characters; Go escapes them even when
	// HTML escaping is disabled. Preserve their compact form in this transport.
	var out []byte
	for i := 0; i < len(data); {
		if data[i] == '\\' {
			start := i
			for i < len(data) && data[i] == '\\' {
				i++
			}
			n := i - start
			out = append(out, data[start:i]...)
			if n%2 == 1 && i+5 <= len(data) && (string(data[i:i+5]) == "u2028" || string(data[i:i+5]) == "u2029") {
				out = out[:len(out)-1]
				if data[i+4] == '8' {
					out = append(out, 0xe2, 0x80, 0xa8)
				} else {
					out = append(out, 0xe2, 0x80, 0xa9)
				}
				i += 5
			}
			continue
		}
		out = append(out, data[i])
		i++
	}
	return out, err
}

func (peer *hubClientConnection) writeNodeResult(ctx context.Context, value any) error {
	data, err := marshalNodeCommandJSON(value)
	if err != nil {
		return err
	}
	peer.writeMu.Lock()
	defer peer.writeMu.Unlock()
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	return peer.connection.Write(ctx, websocket.MessageText, data)
}
