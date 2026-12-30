package quotastop

import (
	"regexp"
	"strings"
)

// omp pins the error that ended a turn above its editor, between two rules
// (hk 11975): "✘ " and the message wrapped at the pane width, its
// "raw-http-request=" path, then ompBannerEnd. Under it come only the session
// title, docked right on the working row, and the editor's status line.
var ompBannerHead = regexp.MustCompile(`^✘ Retry failed after \d+ attempts: `)

const (
	ompBannerEnd = "Dismissed when you send your next message."
	// ompTitleIndent tells the right-docked session title from transcript
	// rows, which omp indents by one column. The title's text is generated per
	// session, so only its place identifies it.
	ompTitleIndent = 8
)

// ompBannerError reads the pinned banner starting at rows[0] as the Command
// Code error row it carries, so the activity rule and the classifier treat it
// like any other. used is the number of rows the banner spans; with no closing
// row it is 1, and the error row's own rules read what follows.
func ompBannerError(rows []string) (message string, used int, ok bool) {
	joined := strings.TrimSpace(rows[0])
	if !strings.HasPrefix(joined, "✘") {
		return "", 0, false
	}
	body, used := joined, 1
	for i := 1; i < len(rows); i++ {
		line := strings.TrimSpace(rows[i])
		if line == "" || ruleLine(line) {
			break
		}
		joined += " " + line
		if text, found := strings.CutSuffix(joined, ompBannerEnd); found {
			body, used = strings.TrimSpace(text), i+1
			break
		}
	}
	head := ompBannerHead.FindString(body)
	if head == "" {
		return "", 0, false
	}
	// The saved request's path, and the hint for rows a narrow pane cuts off,
	// are not part of the message.
	message, _, _ = strings.Cut(body[len(head):], " raw-http-request=")
	message, _, _ = strings.Cut(message, " … +")
	return message, used, creditCommandcodeRow(message) || limitCommandcodeRow(message)
}

// ompBelowBanner reports rows[i] as one omp draws under the pinned banner: the
// editor's status line, or the session title directly above it.
func ompBelowBanner(rows []string, i int) bool {
	if ompStatusLine(rows[i]) {
		return true
	}
	return strings.HasPrefix(rows[i], strings.Repeat(" ", ompTitleIndent)) && i+1 < len(rows) && ompStatusLine(rows[i+1])
}

func ompStatusLine(row string) bool {
	row = strings.TrimSpace(row)
	return strings.HasPrefix(row, "π > ") && strings.Contains(row, "▶")
}
