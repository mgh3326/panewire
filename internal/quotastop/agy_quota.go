package quotastop

// agy's plan limit (hk 11936), read only for a pane whose herdr agent kind is
// agy. Two screens are a stop: the upgrade dialog under the composer, and, once
// it is closed, the warning row above the empty composer. Contract:
// docs/quota-stop.md, "agy's plan limit".

import (
	"regexp"
	"strconv"
	"strings"
	"time"
)

var (
	// agyWarning is the warning row's sentence, joined with the rows it wrapped
	// onto. "limit" is a whole word, so the advert's "rate limits" under a
	// shorter sentence does not stand in for it.
	agyWarning = regexp.MustCompile(`^⚠️?\s*You[’']ve reached your Antigravity\b.*\blimit\b.*\bResets\b`)
	// agyDialogHead is the dialog's first row. The plan name decides nothing.
	agyDialogHead = regexp.MustCompile(`^Quota limit reached\s+\(.+\)$`)
	// The reset is host-local and has no year. Each shape reads its own wording.
	agyDialogReset  = regexp.MustCompile(`\bWait until quota resets ([A-Za-z]{3}) (\d{1,2}) at (\d{1,2}:\d{2}) ?([AP]M)\b`)
	agyWarningReset = regexp.MustCompile(`\bResets ([A-Za-z]{3}) (\d{1,2}) at (\d{1,2}:\d{2}) ?([AP]M)\b`)
)

// AgyQuotaDialogShown reports whether the visible screen of a pane whose herdr
// agent kind is agent may have agy's plan-limit dialog open; false for every
// other and unknown kind. It guards every key and prompt: the dialog's
// preselected row buys a plan and the next one buys credits. It is looser than
// the stop rule on purpose, so a narrow or cut dialog still refuses. The dialog
// is drawn under the composer, so only the rows below the last rule are read:
// the dialog's words in the transcript do not count.
func AgyQuotaDialogShown(agent, screen string) bool {
	if !strings.EqualFold(agent, "agy") {
		return false
	}
	rows := strings.Split(screen, "\n")
	below := 0
	for i, row := range rows {
		if ruleLine(strings.TrimSpace(row)) {
			below = i + 1
		}
	}
	flat := strings.ToLower(strings.Join(strings.Fields(strings.Join(rows[below:], " ")), ""))
	if !strings.Contains(flat, "keyboard:") {
		return false
	}
	return strings.Contains(flat, "quotalimitreached") || strings.Contains(flat, "waituntilquotaresets") || strings.Contains(flat, "addaicredits")
}

// classifyAgy reads an agy pane's plan-limit stop, the open dialog first.
func classifyAgy(screen string, now time.Time, local *time.Location) (Stop, bool) {
	rows := strings.Split(strings.ReplaceAll(screen, "\r", ""), "\n")
	stop := Stop{Pool: "agy", Window: "7d"}
	if block, ok := agyDialog(rows); ok {
		stop.Choice = true
		stop.Reset = agyReset(agyDialogReset, block, now, local)
		return stop, true
	}
	block, ok := agyWarningAboveComposer(rows)
	if !ok {
		return Stop{}, false
	}
	stop.Reset = agyReset(agyWarningReset, block, now, local)
	return stop, true
}

// agyDialog returns the open dialog's rows joined, when the dialog is the
// screen's last block: the head row at the left edge, the option rows (the
// selected one behind ">", the rest indented), the "Keyboard:" row, and under
// it at most the one indented status row.
func agyDialog(rows []string) (string, bool) {
	i := len(rows) - 1
	for i >= 0 && strings.TrimSpace(rows[i]) == "" {
		i--
	}
	if i >= 0 && strings.HasPrefix(rows[i], " ") {
		i--
		for i >= 0 && strings.TrimSpace(rows[i]) == "" {
			i--
		}
	}
	if i < 0 || !strings.HasPrefix(rows[i], "Keyboard:") {
		return "", false
	}
	end, selected := i, false
	for i--; i >= 0; i-- {
		row := strings.TrimRight(rows[i], " \t")
		switch {
		case agyDialogHead.MatchString(row):
			return agyJoin(rows[i : end+1]), selected
		case strings.HasPrefix(row, "> "):
			selected = true
		case row != "" && !strings.HasPrefix(row, " "):
			return "", false
		}
	}
	return "", false
}

// agyWarningAboveComposer returns the last warning row joined with its block,
// when the empty composer follows it. agy indents what an answer says and marks
// what a tool or a user turn writes, so the block is the flush-left, unmarked
// rows under the warning (the plan advert, the upgrade link, the Error ID).
// Anything else before the composer is later output or a later turn.
func agyWarningAboveComposer(rows []string) (string, bool) {
	start := -1
	for i, row := range rows {
		if strings.HasPrefix(row, "⚠") {
			start = i
		}
	}
	if start < 0 {
		return "", false
	}
	i := start + 1
	for i < len(rows) && agyBlockRow(rows[i]) {
		i++
	}
	block := agyJoin(rows[start:i])
	if !agyWarning.MatchString(block) {
		return "", false
	}
	// The empty composer: a rule, the bare prompt mark, a rule.
	for _, want := range []func(string) bool{ruleLine, func(row string) bool { return row == ">" }, ruleLine} {
		for i < len(rows) && strings.TrimSpace(rows[i]) == "" {
			i++
		}
		if i == len(rows) || !want(strings.TrimSpace(rows[i])) {
			return "", false
		}
		i++
	}
	for _, row := range rows[i:] {
		if !agyFooterRow(row) {
			return "", false
		}
	}
	return block, true
}

// agyBlockRow reports a row that can belong to the warning's own block.
func agyBlockRow(row string) bool {
	if strings.TrimSpace(row) == "" || strings.HasPrefix(row, " ") || ruleLine(strings.TrimSpace(row)) {
		return false
	}
	for _, mark := range []string{"●", "○", "⏺", "▸", "⚠", ">"} {
		if strings.HasPrefix(row, mark) {
			return false
		}
	}
	return true
}

// agyFooterRow reports a row agy draws under its composer. "esc to cancel"
// there means a turn is running, so the pane is not stopped.
func agyFooterRow(row string) bool {
	if strings.Contains(strings.ToLower(row), "esc to cancel") {
		return false
	}
	return strings.TrimSpace(row) == "" || strings.HasPrefix(row, " ") ||
		strings.HasPrefix(row, "? for shortcuts") || strings.HasPrefix(row, "Antigravity CLI")
}

func agyJoin(rows []string) string {
	return strings.Join(strings.Fields(strings.Join(rows, " ")), " ")
}

// agyReset is the next such host-local date from now on, or zero when the text
// does not read. The year after is tried too, for a passed date and for a date
// this year does not have.
func agyReset(pattern *regexp.Regexp, block string, now time.Time, local *time.Location) time.Time {
	m := pattern.FindStringSubmatch(block)
	if m == nil {
		return time.Time{}
	}
	year := now.In(local).Year()
	for _, y := range []int{year, year + 1} {
		value := m[1] + " " + m[2] + " " + strconv.Itoa(y) + " " + m[3] + m[4]
		if at, err := time.ParseInLocation("Jan 2 2006 3:04PM", value, local); err == nil && !at.Before(now) {
			return at.UTC()
		}
	}
	return time.Time{}
}
