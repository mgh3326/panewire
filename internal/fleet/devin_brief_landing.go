package fleet

import (
	"regexp"
	"strings"
	"time"

	"github.com/mgh3326/panewire/internal/quotastop"
)

// Devin draws a submitted turn as rows that start with a bar, the first row
// ending in a right-aligned clock; its composer row starts with a prompt mark.
const devinTurnBar = "┃"

var devinTurnClock = regexp.MustCompile(`\s\d{2}:\d{2}$`)

// devinTurns returns the [start, end) row ranges of the bar-marked turns on a
// Devin screen, in screen order.
func devinTurns(lines []string) [][2]int {
	var turns [][2]int
	for i := 0; i < len(lines); i++ {
		if !strings.HasPrefix(lines[i], devinTurnBar) {
			continue
		}
		end := i + 1
		for end < len(lines) && strings.HasPrefix(lines[end], devinTurnBar) {
			end++
		}
		turns = append(turns, [2]int{i, end})
		i = end - 1
	}
	return turns
}

// devinTurnText is a turn's text with the bar and the first row's trailing
// clock removed and all whitespace ignored, so a wrapped row joins its words.
func devinTurnText(lines []string, turn [2]int) string {
	var b strings.Builder
	for i := turn[0]; i < turn[1]; i++ {
		row := strings.TrimPrefix(lines[i], devinTurnBar)
		if i == turn[0] {
			row = devinTurnClock.ReplaceAllString(row, "")
		}
		b.WriteString(row)
	}
	return compact(b.String())
}

// devinBriefLanded reports whether a Devin pane that is idle again took the
// brief although its first prompt met the free model rate limit at once
// (hk 11229). The screen shows the brief as its last turn with the limit
// banner under it, and the pane did not already show that turn before the
// send. Landing here is the same as a working landing: nothing more is typed,
// and the stop then goes through the quota-stop path (docs/quota-stop.md).
func devinBriefLanded(kind, status, screen, initial, brief string, now time.Time) bool {
	if kind != "devin" || (status != "idle" && status != "done") {
		return false
	}
	want := compact(brief)
	initialLines := cleanScreen(initial)
	for _, turn := range devinTurns(initialLines) {
		if devinTurnText(initialLines, turn) == want {
			return false
		}
	}
	lines := cleanScreen(screen)
	turns := devinTurns(lines)
	if len(turns) == 0 {
		return false
	}
	last := turns[len(turns)-1]
	if devinTurnText(lines, last) != want {
		return false
	}
	if _, ok := quotastop.ClassifyAgent(screen, "devin", now, time.Local); !ok {
		return false
	}
	// The banner must sit below the turn: the rows under the turn read as a stop.
	below := strings.Join(lines[last[1]:], "\n")
	_, ok := quotastop.ClassifyAgent(below, "devin", now, time.Local)
	return ok
}
