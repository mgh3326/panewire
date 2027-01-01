package quotastop

import (
	"regexp"
	"strings"
	"unicode"

	"golang.org/x/text/width"
)

// omp pins the error that ended a turn above its editor, between two rules
// (hk 11975): "✘ " and the message wrapped at the pane width, its
// "raw-http-request=" path, then ompBannerEnd. The message starts with the
// retry prefix only when the error was retried (hk 11985). Under the banner
// come only the session title, docked right on the working row, and the
// editor's status line.
var ompBannerHead = regexp.MustCompile(`^✘ (Retry failed after \d+ attempts: )?`)

const (
	ompBannerEnd = "Dismissed when you send your next message."
	// ompTitleIndent tells the right-docked session title from transcript
	// rows, which omp indents by one column, when the title does not end at
	// the banner rule's column. The title's text is generated per session, so
	// only its place identifies it.
	ompTitleIndent = 8
)

// ompBannerError reads the pinned banner starting at rows[0] as the Command
// Code error row it carries, so the activity rule and the classifier treat it
// like any other. used is the number of rows the banner spans; with no closing
// row it is 1, and the error row's own rules read what follows. Without that
// row only the retried form is a banner: a bare "✘ " line is not omp's. edge
// is the column the rule under the closing row ends at, 0 with no such rule.
func ompBannerError(rows []string) (message string, used, edge int, ok bool) {
	joined := strings.TrimSpace(rows[0])
	if !strings.HasPrefix(joined, "✘") {
		return "", 0, 0, false
	}
	body, used, closed := joined, 1, false
	for i := 1; i < len(rows); i++ {
		line := strings.TrimSpace(rows[i])
		if line == "" || ruleLine(line) {
			break
		}
		joined += " " + line
		if text, found := strings.CutSuffix(joined, ompBannerEnd); found {
			body, used, closed = strings.TrimSpace(text), i+1, true
			break
		}
	}
	head := ompBannerHead.FindStringSubmatch(body)
	if head == nil || !closed && head[1] == "" {
		return "", 0, 0, false
	}
	if closed && used < len(rows) && ruleLine(strings.TrimSpace(rows[used])) {
		edge = ompEndColumn(rows[used])
	}
	// The saved request's path, and the hint for rows a narrow pane cuts off,
	// are not part of the message.
	message, _, _ = strings.Cut(body[len(head[0]):], " raw-http-request=")
	message, _, _ = strings.Cut(message, " … +")
	return message, used, edge, creditCommandcodeRow(message) || limitCommandcodeRow(message)
}

// ompBelowBanner reports rows[i] as one omp draws under the pinned banner: the
// editor's status line, or the session title directly above it. omp docks the
// title to the right without shortening it, so a long one is indented little
// and is told by ending at edge, the banner rule's column.
func ompBelowBanner(rows []string, i, edge int) bool {
	if ompStatusLine(rows[i]) {
		return true
	}
	if i+1 >= len(rows) || !ompStatusLine(rows[i+1]) {
		return false
	}
	return strings.HasPrefix(rows[i], strings.Repeat(" ", ompTitleIndent)) || edge > 0 && ompEndColumn(rows[i]) == edge
}

// ompEndColumn is the display cell row's last non-blank character ends at: a
// wide or fullwidth character takes two cells, a combining or format mark none.
func ompEndColumn(row string) (column int) {
	for _, r := range strings.TrimRight(row, " \t") {
		if unicode.In(r, unicode.Mn, unicode.Me, unicode.Cf) {
			continue
		}
		column++
		if kind := width.LookupRune(r).Kind(); kind == width.EastAsianWide || kind == width.EastAsianFullwidth {
			column++
		}
	}
	return column
}

func ompStatusLine(row string) bool {
	row = strings.TrimSpace(row)
	return strings.HasPrefix(row, "π > ") && strings.Contains(row, "▶")
}
