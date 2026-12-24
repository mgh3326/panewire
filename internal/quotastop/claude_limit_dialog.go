package quotastop

import (
	"regexp"
	"strconv"
	"strings"
)

// Claude Code's limit dialog (hk 10462, docs/quota-stop.md): the rows Claude
// Code 2.1.358 draws under its "You've hit your … limit" row.
var (
	claudeResetOffer   = regexp.MustCompile(`^You have a limit reset to use by (?:Jan|Feb|Mar|Apr|May|Jun|Jul|Aug|Sep|Oct|Nov|Dec) [0-9]{1,2}: \S+$`)
	claudeDialogOption = regexp.MustCompile(`^(❯ )?([0-9]+)\. \S`)
)

const (
	claudeDialogQuestion = "What do you want to do?"
	claudeDialogFooter   = "enter to confirm · esc to cancel"
)

// claudeLimitChrome reads the rows under a Claude limit row and returns how
// many of them are that limit's own chrome, and whether they hold the dialog.
// The reset offer counts only directly under the limit row. The dialog counts
// only complete and in order: a full-width "▔" rule, the question, options
// numbered from 1 with one of them selected, and the footer, with nothing but
// blank rows between them. Option wording is not read, because Claude changes
// it. Any part missing leaves every dialog row to be read as output.
func claudeLimitChrome(rows []string) (n int, dialog bool) {
	if len(rows) > 0 && claudeResetOffer.MatchString(strings.TrimSpace(rows[0])) {
		n = 1
	}
	i := n
	// next returns the next non-blank row, or "" at the end of the screen.
	next := func() string {
		for ; i < len(rows); i++ {
			if row := strings.TrimRight(rows[i], " \t"); row != "" {
				i++
				return row
			}
		}
		return ""
	}
	// The rule is full width, so it starts at the left edge: a rule quoted in a
	// message or an answer is indented.
	if rule := next(); rule == "" || strings.Trim(rule, "▔") != "" {
		return n, false
	}
	if strings.TrimSpace(next()) != claudeDialogQuestion {
		return n, false
	}
	options, selected := 0, 0
	for {
		row := strings.TrimSpace(next())
		if row == claudeDialogFooter {
			break
		}
		m := claudeDialogOption.FindStringSubmatch(row)
		if m == nil || m[2] != strconv.Itoa(options+1) {
			return n, false
		}
		options++
		if m[1] != "" {
			selected++
		}
	}
	if selected != 1 {
		return n, false
	}
	return i, true
}
