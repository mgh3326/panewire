// Package claudeaccount reads the screens a running Claude Code session stops
// at when the Claude login of its host changes (hk 11019): a notice row above
// the composer, and the account choice the next submitted message opens. The
// choice preselects "Exit Claude Code", so a return typed there ends the
// session, and herdr reports the pane idle or done. Nothing may be typed or
// pressed in a pane that shows either. Contract:
// docs/relay-harness-delivery.md, "The account choice".
package claudeaccount

import "strings"

const (
	title        = "This session belongs to another account"
	noticePrefix = "∷ " + title
	footer       = "enter to confirm · esc to exit"
)

// PromptShown reports whether visible, a Claude pane's visible screen, shows
// the account choice or the notice of it. The rows are read by where they
// stand, so the same words in a transcript, a brief, a quoted block or a
// composer draft are not a match.
func PromptShown(visible string) bool {
	rows := strings.Split(visible, "\n")
	for i, row := range rows {
		rows[i] = strings.TrimRight(row, " \t\r")
	}
	return dialogShown(rows) || noticeShown(rows)
}

// dialogShown is the account choice: a rule that starts at the left edge, the
// title row, at least one option row with the selection glyph, and the footer,
// with nothing but blank rows after it. Claude changes the option wording, so
// none of it is required.
func dialogShown(rows []string) bool {
	last := len(rows) - 1
	for last >= 0 && rows[last] == "" {
		last--
	}
	if last < 0 || strings.TrimSpace(rows[last]) != footer {
		return false
	}
	rule := last - 1
	for rule >= 0 && !(rows[rule] != "" && strings.Trim(rows[rule], "▔") == "") {
		rule--
	}
	if rule < 0 {
		return false
	}
	at := nextRow(rows, rule+1)
	if strings.TrimSpace(rows[at]) != title {
		return false
	}
	for _, row := range rows[at+1 : last] {
		if strings.HasPrefix(strings.TrimSpace(row), "❯") {
			return true
		}
	}
	return false
}

// noticeShown is the notice: a row that starts at the left edge with the
// title behind "∷", with only blank rows between it and the composer's upper
// divider. A pane narrower than the notice wraps it onto indented rows, which
// are read as part of it.
func noticeShown(rows []string) bool {
	for i, row := range rows {
		if !strings.HasPrefix(row, "∷ ") {
			continue
		}
		text, next := row, i+1
		for next < len(rows) && strings.HasPrefix(rows[next], " ") {
			text += " " + strings.TrimSpace(rows[next])
			next++
		}
		if !strings.HasPrefix(text, noticePrefix) || next >= len(rows) {
			continue
		}
		// The divider may carry the session title, so only its ends are read.
		divider := rows[nextRow(rows, next)]
		if strings.HasPrefix(divider, strings.Repeat("─", 8)) && strings.HasSuffix(divider, "─") {
			return true
		}
	}
	return false
}

// nextRow is the index of the first row at or after from that is not blank, or
// of the last row.
func nextRow(rows []string, from int) int {
	for from < len(rows)-1 && rows[from] == "" {
		from++
	}
	return from
}
