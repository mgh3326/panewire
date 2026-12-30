// Package quotastop recognises a CLI quota or rate-limit stop on one visible
// pane screen. It is shared by the root package's quota-stop manager and the
// fleet job watcher, and it never sends input to a pane.
package quotastop

import (
	"regexp"
	"strconv"
	"strings"
	"time"
	"unicode"
)

// Stop is evidence from a single visible screen, not proof that sending
// input to the pane is safe. An unknown reset is represented by a zero time.
type Stop struct {
	CreditExhaustedAt time.Time
	Pool              string
	// Window names the window on a Devin paid quota banner.
	Window string
	Reset  time.Time
	Choice bool
	// PoolFromProfile marks a stop whose text names the Devin account limit
	// but not the rung that drew it (Devin's request rate limit, hk 4644):
	// the caller names the pool from the running profile instead.
	PoolFromProfile bool
	// PaneSeq is the herdr state_change_seq of the pane when the stop was
	// observed, zero when unknown. The announcement carries it so the node can
	// refuse to close a pane that left that state (hk 5690). It is not part of
	// what a screen shows and no classifier sets it.
	PaneSeq int64
	// AutoContinue marks a Claude usage-limit stop whose footer says Claude
	// continues by itself at the reset ("Continuing automatically at …", hk
	// 8445). A typed resume may cancel that continue, so no resume is typed
	// into such a pane.
	AutoContinue bool
}

// SamePool reports whether pool names this stop's pool. A stop whose pool the
// running profile decides matches either Devin pool: the screen cannot tell a
// free rung's limit from a paid rung's, so a resume guard must not read that
// difference as a changed screen.
func (s Stop) SamePool(pool string) bool {
	if s.PoolFromProfile {
		return pool == "devin" || pool == "devin-free"
	}
	return s.Pool == pool
}

var (
	// devin matches the phrase anywhere in the status line: the live screen
	// prefixes it with "▲ Something went wrong — ".
	devin = regexp.MustCompile(`(?i)reached free model rate limit(?:\s|[·.…:]|$)`)
	// devinPaid is the paid Devin weekly window spent (hk 4545). It is the devin
	// pool, not devin-free: paid devin-ds41 spends the account's paid window.
	// The dash between the head and the weekly sentence is optional so the
	// two-row banner (hk 7922) reads the same once statusBlock joins its body:
	// the anchor row carries "Quota exhausted" alone and the next body row
	// starts the weekly sentence.
	devinPaid = regexp.MustCompile(`(?i)quota exhausted\s*(?:[—–-]\s*)?your weekly usage quota has been exhausted(?:\s|[·.…:]|$)`)
	// Daily quota wording is accepted only with Devin's distinctive banner mark;
	// without it, an identical transcript row is indistinguishable from a stop.
	devinDailyPaid = regexp.MustCompile(`(?i)^▲\s*(?:something went wrong\s*[—–-]\s*)?quota exhausted\s*(?:[—–-]\s*)?your daily usage quota has been exhausted(?:\s|[·.…:]|$)`)
	// This stricter form closes daily continuation only when the sentence ends
	// the joined row. Devin's captured banner puts usage guidance after it.
	devinDailyPaidSentenceComplete = regexp.MustCompile(`(?i)^▲\s*(?:something went wrong\s*[—–-]\s*)?quota exhausted\s*(?:[—–-]\s*)?your daily usage quota has been exhausted[.·.…:]*$`)
	// devinDailyHead is the marked banner's heading, up to its daily sentence.
	devinDailyHead = regexp.MustCompile(`(?i)^▲\s*(?:something went wrong\s*[—–-]\s*)?quota exhausted\s*(?:[—–-]\s*)?`)
	// devinDailyPaidPrefix lets the marked daily banner open its wrapped body at
	// any word boundary in the sentence. The marker and quota heading keep it
	// from promoting quoted text to a status.
	devinDailyPaidPrefix = regexp.MustCompile(`(?i)^▲\s*(?:something went wrong\s*[—–-]\s*)?quota exhausted(?:\s*[—–-](?:\s*your(?:\s+daily(?:\s+usage(?:\s+quota(?:\s+has(?:\s+been(?:\s+exhausted)?)?)?)?)?)?)?)?$`)
	// devinPaidAnchor is the first row of the two-row paid banner (hk 7922):
	// the head row reads exactly "Quota exhausted" after its glyph and spaces.
	// It is never a stop alone; statusBlock joins the wrapped body (the
	// devinRequest wrap pattern) and devinPaidText reads its sentence from
	// the joined text.
	devinPaidAnchor = regexp.MustCompile(`(?i)^(?:▲\s*)?quota exhausted$`)
	// devinRequest is Devin's short request-rate-limit stop (hk 4644). Its
	// message wraps across rows, so only the first row is matched here;
	// statusBlock joins the continuation.
	devinRequest = regexp.MustCompile(`(?i)reached request rate limit(?:\s|[·.…:]|$)`)
	// claude allows one no-break space before its text: Claude Code draws the
	// corner of a limit row as "⎿", a space and U+00A0 (hk 10462).
	claude = regexp.MustCompile(`(?i)^\x{a0}?you've hit your (?:(?:weekly|session) )?limit(?:\s|[·.:]|$)`)
	// claudeUsage is Claude Code's usage-limit row (hk 8445): the transcript
	// mark ● or the footer mark ⚠ (the footer mark is trimmed by statusPrefixes
	// before the match), then the literal "Usage limit reached ·". Claude
	// continues by itself at the reset; the reset is read by usageClock.
	claudeUsage = regexp.MustCompile(`(?i)^(?:●\s*)?usage limit reached\s+·`)
	// claudeContinue is the footer row Claude draws while it continues by
	// itself ("Continuing automatically at 9:10pm · Esc to cancel …"). It is
	// chrome under a claudeUsage row only, and it marks AutoContinue.
	claudeContinue = regexp.MustCompile(`(?im)^continuing automatically at\s+[0-9]{1,2}(?::[0-9]{2})?\s*(?:am|pm)?(?:\s*·|\s*$)`)
	// claudeTurnSummary is the turn-summary row Claude draws after a turn ends
	// on a usage limit ("✻ Crunched for 1m 30s · done 6:26 PM", hk 8445). It is
	// chrome directly under a claudeUsage row; any later output still ends the stop.
	claudeTurnSummary = regexp.MustCompile(`(?i)^[✻✢✳✶✽*·]\s+\S+\s+for\s+[0-9hms\s]+·\s+done\s+[0-9:]+\s*(?:am|pm)?$`)
	// claudeSelfContinue is the transcript row's own promise that Claude
	// continues at the reset ("set to continue automatically at 9:10pm").
	claudeSelfContinue = regexp.MustCompile(`(?i)\bset to continue automatically\b`)
	// usageClock reads a Claude usage-limit reset: "limit resets 9:10pm" on the
	// footer row or "at 9:10pm" on the continue row. Host-local, no date.
	usageClock = regexp.MustCompile(`(?i)\b(?:at|resets)\s+([0-9]{1,2}:[0-9]{2}\s*(?:AM|PM)?|[0-9]{1,2}\s*(?:AM|PM))(?:(?:\s+|\s*\(\s*)(UTC|GMT|Z)\b\)?)?`)
	// codexSignal is codex's usage-limit sentence. The CLI renders the provider's
	// own message, which spells the apostrophe U+2019 ("You’ve"; hk 4982, the
	// 2026-11-16 codex stop), so both apostrophes are accepted.
	codexSignal = regexp.MustCompile(`(?i)^you[’']ve hit your usage limit[.·:].*try again at`)
	codex       = regexp.MustCompile(`(?i)try again at\s+([0-9]{1,2}:[0-9]{2}\s*(?:AM|PM)?)(?:\s+(UTC|GMT|Z))?`)
	// codexDate is codex's calendar reset ("try again at Nov 17th, 2026 12:02 AM",
	// hk 4982), which the CLI shows in local time.
	codexDate = regexp.MustCompile(`(?i)try again at\s+([A-Za-z]{3,9})\s+(\d{1,2})(?:st|nd|rd|th),?\s+(\d{4})\s+(\d{1,2}:\d{2})\s*(AM|PM)`)
	// codexFooterModel is codex's model row under its prompt, "<model> · <cwd> · …"
	// (hk 8516). The cwd is a path token, so prose with a middle dot is output. The
	// row may also end at the cwd, or carry the warning count after it, anchored to
	// the end of the row (hk 8518).
	codexFooterModel = regexp.MustCompile(`^[A-Za-z][^·]*? · (?:~/|/)\S+(?: · \S|\s*$|\s+⚠\S*\s+\d+\s+warnings?\s+·\s+f2 to view$)`)
	// codexFooterStatus is the status row under the model row, "← for agents ·
	// ? for shortcuts", or the bare "? for shortcuts" without the agents hint, with
	// the warning count and "f2 to view" after it (hk 8516, hk 8518). The end
	// anchor keeps prose that starts with the same words out.
	codexFooterStatus = regexp.MustCompile(`^(?:←\s+for agents\s+·\s+)?\?\s+for shortcuts(?:\s+⚠\S*\s+\d+\s+warnings?\s+·\s+f2 to view)?$`)
	atClock           = regexp.MustCompile(`(?i)\bat\s+([0-9]{1,2}:[0-9]{2}\s*(?:AM|PM)?)(?:\s+(UTC|GMT|Z))?`)
	relative          = regexp.MustCompile(`(?i)reset(?:s)? in\s+(\d+)\s*(seconds?|minutes?|hours?)(?:\s*(?:and\s+|,\s*)?(\d+)\s*(seconds?|minutes?))?`)
	dateReset         = regexp.MustCompile(`(?i)resets?\s+([A-Za-z]{3,9})\s+(\d{1,2}),?\s+(?:at\s+)?(\d{1,2}(?::\d{2})?\s*(?:am|pm))(?:\s+(UTC|GMT|Z)|\s*\(([A-Za-z_]+/[A-Za-z_]+)\))?`)
	// The provider's own credit-exhausted rejection: Anthropic's "Your credit
	// balance is too low to access the Anthropic API" and OpenAI's
	// insufficient_quota / "You exceeded your current quota" (the errors
	// credit_rejection.go reads from a session).
	creditAnthropic = regexp.MustCompile(`(?i)credit balance is too low`)
	creditOpenAI    = regexp.MustCompile(`(?i)^(?:(?:⏺\s*)?(?:(?:(?:original )?error|api error):\s*)?429\b.*(?:insufficient_quota|exceeded your current quota)|(?:error:\s*)?you exceeded your current quota)`)
	// creditCommandcode is the Command Code provider's rejection as omp renders
	// it as an error row, optionally behind omp's retry-failed banner prefix.
	// It anchors on the status and omp's error prefixes, never on the sentence
	// anywhere in ordinary output. The sentence itself
	// may wrap, so creditCommandcodeRowStart also gates its continuation.
	creditCommandcode         = regexp.MustCompile(`(?i)^(?:(?-i:✘ Retry failed after \d+ attempts: ))?(?:⏺\s*)?(?:api error:\s*)?(?:(?:original )?error:\s*)?(?:400|429)\s+you have insufficient credits to make this request`)
	creditCommandcodeHeadFlat = regexp.MustCompile(`(?i)^(?:✘retryfailedafter\d+attempts:)?(?:⏺)?(?:apierror:)?(?:(?:original)?error:)?(?:400|429)`)
	creditCommandcodeRowStart = regexp.MustCompile(`(?i)^(?:(?-i:✘ Retry failed after \d+ attempts: ))?(?:⏺\s*)?(?:api error:\s*)?(?:(?:original )?error:\s*)?(?:400|429)\b`)
	// limitCommandcode is the Command Code provider's window limit as omp
	// renders it as the error row ("Error: 429 You've reached your 5-hour usage
	// limit for your plan. Your limit resets at 2026-11-18T08:31:56.856Z. Please
	// wait for the window to reset or upgrade your plan to continue.
	// (type=rate_limit_error param=RATE_LIMITED)", hk 5183). Only the 5-hour
	// wording is captured; the weekly row is matched by the same sentence with
	// the window named in one word ("weekly", "7-day"), which is a guess until a
	// weekly screen is captured. Like creditCommandcode it anchors on the
	// rendered error row (the status, omp's "Error:" / "API Error:" prefix and
	// the "⏺" mark), never on the sentence anywhere in ordinary output.
	limitCommandcodeNamed = regexp.MustCompile(`^you'vereachedyour[a-z-]+usagelimit`)
	// The retry-failed banner prefix is optional here exactly as for a credit
	// rejection. limitCommandcodeStart is the row's first words alone: a narrow
	// pane wraps the row before the window is named, and the rest joins from the rows
	// below (statusBlockOf). It starts a status only while the row still reads
	// as the start of the sentence (limitMessagePrefix); classification
	// needs limitCommandcodeFull on the joined row.
	limitCommandcodeStart = regexp.MustCompile(`(?i)^(?:(?-i:✘ Retry failed after \d+ attempts: ))?(?:⏺\s*)?(?:(?:api )?error:\s*)?429\s+you[’']ve\b`)
	// limitCommandcodeReset is the row's own reset: an RFC 3339 timestamp.
	// It is read from the row with its whitespace removed, so a timestamp the
	// pane wrapped at its edge still reads whole.
	limitCommandcodeReset = regexp.MustCompile(`(?i)limitresetsat(\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\.\d+)?(?:Z|[+-]\d{2}:\d{2}))`)
)

// Classify reports the quota stop shown as the last activity of screen when the
// pane's agent kind is not known. An indented Devin banner is read only by
// ClassifyAgent, for a devin pane (hk 4680).
func Classify(screen string, now time.Time, local *time.Location) (Stop, bool) {
	return ClassifyAgent(screen, "", now, local)
}

// ClassifyAgent is Classify for a pane whose herdr agent kind is agent. Only a
// devin pane may have an indented banner read as a new limit: a blank row, then
// Devin's banner carrying its limit text and a reset, in the screen's last block
// (indentedDevinBlock, hk 4680 and hk 4690; docs/quota-stop.md, "Last block").
// A user turn after it, or output after a blank row, is not a stop.
func ClassifyAgent(screen, agent string, now time.Time, local *time.Location) (Stop, bool) {
	if local == nil {
		local = time.Local
	}
	// agy's plan limit is read for an agy pane alone: to any other pane its
	// text is ordinary output (hk 11936).
	if strings.EqualFold(agent, "agy") {
		if out, ok := classifyAgy(screen, now, local); ok {
			return out, true
		}
	}
	if _, block, dialog, ok := statusBlockOf(screen, limitRow); ok {
		out, ok := classifyStatus(block, now, local)
		// The dialog's rows are not in the block, so no option or offer date
		// is read as the reset.
		out.Choice = out.Choice || dialog
		return out, ok
	}
	if agent != "devin" {
		return Stop{}, false
	}
	block, ok := indentedDevinBlock(screen)
	if !ok {
		return Stop{}, false
	}
	out, ok := classifyStatus(block, now, local)
	if !ok || !strings.HasPrefix(out.Pool, "devin") || out.Reset.IsZero() {
		return Stop{}, false
	}
	return out, true
}

// classifyStatus reads the pool and reset of a status block already accepted by
// the activity rule. screen is that block, never the whole pane.
func classifyStatus(screen string, now time.Time, local *time.Location) (Stop, bool) {
	var out Stop
	usage := false
	switch {
	case devin.MatchString(screen):
		out.Pool = "devin-free"
	case devinPaid.MatchString(screen):
		out.Pool = "devin"
		out.Window = "7d"
	case devinDailyPaid.MatchString(screen):
		out.Pool = "devin"
		out.Window = "1d"
	case devinRequest.MatchString(screen):
		out.Pool = "devin"
		out.PoolFromProfile = true
	case codexSignal.MatchString(screen) && (strings.Contains(strings.ToLower(screen), "limit") || strings.Contains(strings.ToLower(screen), "quota")):
		out.Pool = "codex"
	case claude.MatchString(screen):
		out.Pool = "claude"
	case claudeUsage.MatchString(screen):
		out.Pool = "claude"
		usage = true
		out.AutoContinue = claudeContinue.MatchString(screen) || claudeSelfContinue.MatchString(screen)
	case creditAnthropic.MatchString(screen):
		// The provider's own rejection is a stop on the pool it names (hk 4982).
		out.Pool = "anthropic-api"
		out.CreditExhaustedAt = now.UTC()
	case creditCommandcode.MatchString(screen):
		if !creditCommandcodeComplete(screen) {
			return out, false
		}
		out.Pool = "commandcode"
		out.CreditExhaustedAt = now.UTC()
	case creditOpenAI.MatchString(screen):
		out.Pool = "openai-api"
		out.CreditExhaustedAt = now.UTC()
	case limitCommandcodeFull(screen):
		// A window limit, not a dialog: its "upgrade your plan" text is not a
		// choice, and its reset is the row's own timestamp (zero when it does
		// not parse, which the manager hands over as reset_unknown).
		out.Pool = "commandcode"
		if m := limitCommandcodeReset.FindStringSubmatch(strings.Join(strings.Fields(screen), "")); m != nil {
			if reset, err := time.Parse(time.RFC3339Nano, m[1]); err == nil {
				out.Reset = reset.UTC()
			}
		}
		return out, true
	default:
		return out, false
	}
	if usage {
		// The footer's "/usage-credits to continue now" is a command hint, not a
		// dialog: only a real option menu makes a usage stop a choice.
		out.Choice = strings.Contains(strings.ToLower(screen), "choose an option")
	} else {
		out.Choice = isChoiceScreen(out.Pool, strings.ToLower(screen))
	}
	if m := relative.FindStringSubmatch(screen); m != nil {
		d, ok := relativeSpan(m[1], m[2])
		if ok && m[3] != "" {
			// "13 hours 9 minutes": the second span adds to the first.
			if extra, extraOK := relativeSpan(m[3], m[4]); extraOK && d <= time.Duration(1<<63-1)-extra {
				d += extra
			}
		}
		if ok {
			if d < maxSpan {
				out.Reset = now.Add(d).UTC()
			}
			return out, true
		}
	}
	if m := dateReset.FindStringSubmatch(screen); m != nil {
		clock := strings.ToUpper(strings.ReplaceAll(m[3], " ", ""))
		layout := "3PM"
		if strings.Contains(clock, ":") {
			layout = "3:04PM"
		}
		month := m[1]
		if len(month) > 3 {
			month = month[:3]
		}
		zone := local
		if m[4] != "" {
			zone = time.UTC
		}
		if m[5] != "" {
			var err error
			zone, err = time.LoadLocation(m[5])
			if err != nil {
				return out, true
			}
		}
		out.Reset = yearlessReset(month+" "+m[2], clock, layout, now, zone)
		return out, true
	}
	if m := codexDate.FindStringSubmatch(screen); m != nil {
		month := m[1]
		if len(month) > 3 {
			month = month[:3]
		}
		value := month + " " + m[2] + " " + m[3] + " " + strings.ToUpper(m[4]) + m[5]
		if parsed, err := time.ParseInLocation("Jan 2 2006 3:04PM", value, local); err == nil {
			out.Reset = parsed.UTC()
		}
		return out, true
	}
	clockMatch := codex.FindStringSubmatch(screen)
	if len(clockMatch) == 0 && (out.Pool == "devin-free" || out.Pool == "devin") {
		clockMatch = atClock.FindStringSubmatch(screen)
	}
	if usage {
		clockMatch = usageClock.FindStringSubmatch(screen)
	}
	if m := clockMatch; m != nil {
		clock := strings.ToUpper(strings.ReplaceAll(m[1], " ", ""))
		layout := "15:04"
		if strings.Contains(clock, "M") {
			layout = "3:04PM"
			if !strings.Contains(clock, ":") {
				// Claude writes an on-the-hour reset as "9pm" (hk 8445).
				layout = "3PM"
			}
		}
		zone := local
		if len(m) > 2 && m[2] != "" {
			zone = time.UTC
		}
		parsed, err := time.ParseInLocation(layout, clock, zone)
		if err == nil {
			t := now.In(zone)
			parsed = time.Date(t.Year(), t.Month(), t.Day(), parsed.Hour(), parsed.Minute(), 0, 0, zone)
			if parsed.Before(now) {
				parsed = parsed.AddDate(0, 0, 1)
			}
			out.Reset = parsed.UTC()
		}
	}
	return out, true
}

// isChoiceScreen reports whether a lower-cased limit screen is a choice dialog
// that waits for someone to pick an option. Claude's options menu and the credit
// wording are such dialogs. Devin's limit banners only advertise an upgrade or
// credits in their text ("Upgrade to Max for higher limits", hk 4680), so for a
// devin pool only the dialog's own menu header makes a choice (hk 4683).
func isChoiceScreen(pool, lower string) bool {
	if strings.HasPrefix(pool, "devin") {
		return strings.Contains(lower, "choose an option")
	}
	return strings.Contains(lower, "upgrade") || strings.Contains(lower, "credits") || strings.Contains(lower, "choose an option") || strings.Contains(lower, "wait until reset") || strings.Contains(lower, "wait for limit") || strings.Contains(lower, "use extra usage")
}

// maxSpan marks a relative span too long for a time.Duration: the stop is
// real, its reset unreadable.
const maxSpan = time.Duration(1<<63 - 1)

// relativeSpan reads "<n> <unit>" as a duration. ok is false for an unparsable
// count; a zero count is a span of 0 (the reset is now, hk 7346), and a span past
// time.Duration is maxSpan.
func relativeSpan(count, unit string) (d time.Duration, ok bool) {
	n, err := strconv.ParseInt(count, 10, 32)
	if err != nil || n < 0 {
		return 0, false
	}
	step := time.Second
	switch strings.ToLower(unit)[0] {
	case 'm':
		step = time.Minute
	case 'h':
		step = time.Hour
	}
	if n > int64(maxSpan/step) {
		return maxSpan, true
	}
	return time.Duration(n) * step, true
}

// statusPrefixes are the TUI marks a limit line can carry before its text: the
// bullet and warning marks, the square (■) and the tool-output corner (⎿).
// The square and corner were seen in a probe of the status line, not in a
// captured stop screen; no captured footer is accepted by chromeLine yet.
const statusPrefixes = "│┃•⚠️■⎿ "

// statusBlock accepts a CLI limit line as the last agent activity, wherever it
// sits on the visible screen. After it may come the CLI's own chrome (rules, an
// empty prompt, the option footer) and typed or injected user turns: the relay's
// directive lands below the limit line, and neither it nor an empty prompt is
// agent output. Any other later row (ordinary output, source code, a completed
// answer) invalidates the stop.
//
// A user turn is exactly one prompt-marked row. Flat screen text cannot tell a
// wrapped or multi-line message from an answer typed under it, so the rows
// after a turn are trusted only once a rule starts the composer: until then
// any non-blank row is agent output (so it is also never taken for a status,
// which keeps a limit quoted in a multi-line message from becoming one). A
// directive that spans several rows therefore fails closed: no stop. The one
// residual risk is an answer whose own row starts with the prompt mark; the
// screen alone cannot rule it out (docs/quota-stop.md).
//
// The returned block is the limit line and the chrome after it, never the
// injected text, so a reset time or an "upgrade" mentioned in a directive
// cannot change the stop.
func statusBlock(screen string) (string, bool) {
	_, block, _, ok := statusBlockOf(screen, limitRow)
	return block, ok
}

// statusBlockOf is statusBlock for any status row isStatus accepts, and also
// returns the status row itself, and whether Claude's limit dialog is drawn
// under it (claudeLimitChrome). CreditExhausted reads the same activity rule,
// so a credit rejection quoted by an answer is not a stop.
func statusBlockOf(screen string, isStatus func(string) bool) (string, string, bool, bool) {
	var status, retry string
	var tail []string
	found, later, open, gap := false, false, false, false
	// limitOpen marks a Devin banner whose message can wrap onto indented body
	// rows (free-model hk 4680, request rate hk 4644, daily quota hk 8558). Those
	// rows extend the limit line instead of counting as later output; the flag
	// clears at the banner's closing sentence or at any row that ends the block.
	limitOpen, limitIndent := false, 0
	// Claude's composer (hk 8475): afterPrompt marks the row after the empty
	// prompt, afterEdge the rule that closes the composer. A status row drawn
	// right under that rule is boxed. Claude's continue footer under a boxed
	// usage row starts the status area: every row below it is chrome.
	afterPrompt, afterEdge, boxed, statusArea := false, false, false, false
	// dialog marks the rows after Claude's limit dialog (hk 10462).
	dialog := false
	rows := strings.Split(strings.ReplaceAll(screen, "\r", ""), "\n")
	for i := 0; i < len(rows); i++ {
		raw := rows[i]
		line := strings.TrimSpace(raw)
		indent := len(raw) - len(strings.TrimLeft(raw, " \t"))
		trimmedLine := line
		acceptStatus := func(candidate string) bool {
			if strings.HasPrefix(candidate, "✘") && !strings.HasPrefix(trimmedLine, "✘") {
				return false
			}
			return isStatus(candidate)
		}
		prevEdge := afterEdge
		afterEdge = ruleLine(line) && afterPrompt
		afterPrompt = promptChrome(line)
		// chrome counts the rows under a Claude limit row that belong to it, and
		// menu reports the dialog among them.
		chrome, menu := 0, false
		if stripped := strings.TrimLeft(line, statusPrefixes); claude.MatchString(stripped) && acceptStatus(stripped) {
			chrome, menu = claudeLimitChrome(rows[i+1:])
		}
		// The dialog closes the screen: any row under it is later output, except
		// a new limit row, which starts a new status.
		if dialog && line != "" && !acceptStatus(strings.TrimLeft(line, statusPrefixes)) {
			later = true
		}
		switch {
		case statusArea && indent == 0 && line != "" && !acceptStatus(strings.TrimLeft(line, statusPrefixes)):
			// Flush-left rows under the continue footer are not Claude's status area
			// (hk 8475 review): a typed turn, a composer, or transcript output shows
			// the pane has moved on, and the stop ends even with no composer after it.
			// The area ends here, so no later indented row is read as its chrome. A
			// typed turn opens its user turn as base does: the rows after it are not a
			// new status until a blank row.
			statusArea = false
			later = true
			if userTurn(line) && !promptChrome(line) {
				open, gap = true, false
			}
		case statusArea && !acceptStatus(strings.TrimLeft(line, statusPrefixes)):
			// Indented rows under the continue footer are the statusline hook's and
			// the permission row, chrome whatever their wording. They are not kept in
			// the block, so no statusline text can change the stop's pool or reset. A
			// row that isStatus accepts is a new limit: it falls through and starts a
			// new status.
		case line == "" || ruleLine(line):
			open = open && line == ""
			gap = gap || line == ""
			limitOpen = false
			tail = append(tail, line)
		case limitOpen && indent > 0 && indent >= limitIndent && !promptChrome(line) && !userTurn(line) && !footerLine(line):
			status += " " + line
			tail = nil
			limitOpen = !requestLimitComplete(status) && !devinDailyPaidSentenceComplete.MatchString(strings.TrimSpace(status)) && !devinDailyBannerEnded(status)
		case !open && len(tail) == 0 && indent > 0 && indent >= limitIndent && devinDailyGuidanceContinues(status, line):
			// A marked row that already holds the daily sentence wraps its usage
			// guidance below it (hk 8566). Only the banner's own words join, and
			// only directly under it; any other row is output.
			status += " " + line
		case open && !menu && !promptChrome(line) && !userTurn(line) && !freshLimitAfterTurn(raw, line, gap, acceptStatus):
			// Under a user turn with no rule yet: agent output or a message
			// row of unknown ownership. A flush-left status after a blank row
			// is the exception: it is how a new limit follows a user turn. The
			// two-row paid anchor is indented like every Devin banner, so it is
			// the second exception: the weekly sentence still has to follow in
			// the joined text, and every other limit row stays gated (hk 7922).
			// A Claude limit row with its complete dialog is the other one: the
			// dialog is drawn where the composer would be, so the row is Claude's
			// answer to that turn (hk 10462).
			later = true
		case promptChrome(line) || !open && footerLine(line) &&
			(!devinModelFooterHintRow(line) || prevEdge) && (!devinModelFooterGaugeRow(line) || prevEdge):
			tail = append(tail, line)
		case !open && composerLabelRule(line):
			tail = append(tail, "────")
		case userTurn(line):
			open, gap = true, false
			if found && commandcodeRetryBanner(status) {
				later = true
			}
		default:
			dailyRow := devinDailyPaidRow(line)
			line = strings.TrimLeft(line, statusPrefixes)
			if found && creditCommandcodeRow(status) && creditCommandcodeWrapContinues(status, line) {
				// The Command Code error can wrap at any row boundary, including
				// inside its provider type suffix. Continue only while the joined
				// text remains a prefix of a complete provider error.
				status += " " + line
				tail = nil
			} else if found && creditCommandcodeRow(status) && !creditCommandcodeComplete(status) && !acceptStatus(line) {
				// An invalid continuation closes this candidate. Do not reinterpret
				// a trailing insufficient_quota fragment as a new OpenAI error.
				later = true
			} else if found && commandcodeCompleteStatus(status) && ompCommandcodeChromeRow(line) {
				tail = append(tail, line)
			} else if found && creditCommandcodeComplete(status) && creditCommandcodeContinuationRow(line) {
				// Keep omp's known wrapped error tail with the status row even if
				// a fragment such as insufficient_quota resembles OpenAI's error.
				tail = append(tail, line)
			} else if acceptStatus(line) && (!devinDailyPaidRow(line) || dailyRow) {
				status, tail, found, later, open = line, nil, true, false, false
				dialog = menu
				i += chrome
				statusArea = false
				boxed = prevEdge
				retry = ""
				limitOpen, limitIndent = (devin.MatchString(line) || devinRequest.MatchString(line) || devinPaidAnchor.MatchString(line) || devinDailyPaidPrefix.MatchString(line)) && !requestLimitComplete(line) && !devinDailyPaidSentenceComplete.MatchString(strings.TrimSpace(line)), indent
			} else if found && limitCommandcodeStart.MatchString(status) && !limitMessageDone(status) && limitMessagePrefix(status+" "+line) {
				// omp's window-limit row wraps, at a word or inside one; its
				// next rows join it while the whole still reads as the
				// sentence, up to the "(type=…)" suffix (hk 5183).
				status += " " + line
				tail = nil
			} else if found && limitCommandcodeStart.MatchString(status) && limitMessageDone(status) && limitRetryContinues(retry, line) {
				// omp's retry notice under the closed limit row, wrapped or
				// not, is the harness's chrome; the limit stays the last
				// activity.
				retry += " " + line
				tail = append(tail, line)
			} else if found && limitCommandcodeStart.MatchString(status) && creditDiagnosticRow(line) {
				tail = append(tail, line)
			} else if found && creditRow(status) && (creditDiagnosticRow(line) || creditContinuationRow(line)) {
				// omp writes its own diagnostic path under the rejection
				// ("raw-http-request=<file>", hk 4982) and the rejection itself
				// may wrap onto a continuation row (hk 5138). Both are the
				// harness's chrome, not output: the rejection stays the last
				// activity.
				tail = append(tail, line)
			} else if found && codexSignal.MatchString(status) && !codexDate.MatchString(status) && codexDate.MatchString(status+" "+line) {
				// codex wraps its reset date across rows: the limit row ends at
				// "try again at Dec" and the row below finishes it (hk 8516). Only
				// a row that completes the date joins; any other row is output.
				status += " " + line
				tail = nil
			} else if found && codexSignal.MatchString(status) && (codexFooterModel.MatchString(line) || codexFooterStatus.MatchString(line)) {
				// codex's footer under its prompt is chrome, not output after the
				// limit (hk 8516). Either of its two rows is enough.
				tail = append(tail, line)
			} else if found && claudeUsage.MatchString(status) && (claudeContinue.MatchString(line) || claudeTurnSummary.MatchString(line)) {
				// Claude's footer under its usage-limit row: it says the pane
				// continues at the reset by itself (hk 8445). Chrome, not output.
				// Under a boxed usage row it opens the status area (hk 8475).
				tail = append(tail, line)
				if boxed && claudeContinue.MatchString(line) {
					statusArea = true
				}
			} else {
				later = true
				limitOpen = false
			}
		}
	}
	if !found || later {
		return "", "", false, false
	}
	return status, status + "\n" + strings.Join(tail, "\n"), dialog, true
}

// freshLimitAfterTurn reports whether line is a new limit row following a
// user turn after a blank row: how a new limit follows the user's message.
// Any pool's row counts when flush-left. The two-row paid anchor counts too
// although it is indented like every Devin banner; the anchored row alone is
// never a stop, so the weekly sentence still has to follow in the joined
// text, and every other limit row stays gated (hk 7922).
func freshLimitAfterTurn(raw, line string, gap bool, isStatus func(string) bool) bool {
	if !gap {
		return false
	}
	stripped := strings.TrimLeft(line, statusPrefixes)
	if !isStatus(stripped) {
		return false
	}
	if devinDailyPaidRow(stripped) && !devinDailyPaidRow(strings.TrimSpace(raw)) {
		return false
	}
	if !strings.HasPrefix(raw, " ") && !strings.HasPrefix(raw, "\t") {
		return true
	}
	return devinPaidAnchor.MatchString(stripped) || devinDailyPaidRow(stripped)
}

func devinDailyPaidRow(line string) bool {
	return devinDailyPaid.MatchString(line) || devinDailyPaidPrefix.MatchString(line)
}

// devinDailyBannerText is the captured daily banner from its sentence to its
// last guidance row, and devinDailyBannerLast the words that end it. Both are
// read with whitespace removed, so a wrap at any width compares equal.
var (
	devinDailyBannerText = devinFlat("Your daily usage quota has been exhausted. Your ChatGPT plan pays for GPT models in Devin, not for Devin usage quota. Switch to a GPT model to keep working on your plan, or visit https://app.devin.ai/settings/usage to purchase on-demand usage or turn on auto-reload.")
	devinDailyBannerLast = devinFlat("turn on auto-reload.")
)

func devinFlat(text string) string {
	return strings.ToLower(strings.Join(strings.Fields(text), ""))
}

// devinDailyBannerEnded reports a joined daily banner that has reached its last
// guidance row, after which no row continues it.
func devinDailyBannerEnded(status string) bool {
	return devinDailyPaid.MatchString(status) && strings.HasSuffix(devinFlat(status), devinDailyBannerLast)
}

// devinDailyGuidanceContinues reports whether line continues a marked daily
// banner that already holds its sentence: the joined text from the sentence on
// is still the start of the captured banner.
func devinDailyGuidanceContinues(status, line string) bool {
	if !devinDailyPaid.MatchString(status) {
		return false
	}
	joined := status + " " + line
	return strings.HasPrefix(devinDailyBannerText, devinFlat(joined[len(devinDailyHead.FindString(joined)):]))
}

// requestLimitComplete reports whether the joined Devin request-rate-limit
// banner has reached its closing sentence. Until then its message may wrap
// onto the next banner-body rows; after it no row can be a continuation.
func requestLimitComplete(text string) bool {
	return strings.Contains(strings.ToLower(text), "send a message to retry")
}

// limitRow reports a row that is a CLI limit line or a provider
// credit-exhausted rejection: both are a stop on the pool they name.
func limitRow(line string) bool {
	line = strings.TrimLeft(line, statusPrefixes)
	return devin.MatchString(line) || devinPaidText(line) || devinPaidAnchor.MatchString(line) || devinDailyPaidPrefix.MatchString(line) || devinRequest.MatchString(line) || claude.MatchString(line) || claudeUsage.MatchString(line) || codexSignal.MatchString(line) || creditRow(line) || limitCommandcodeRow(line)
}

func devinPaidText(text string) bool {
	return devinPaid.MatchString(text) || devinDailyPaid.MatchString(text)
}

// limitCommandcodeFull reports a screen block that opens with the whole
// window-limit sentence's start, "429 You've reached your <window> usage
// limit", wrapped or not.
func limitCommandcodeFull(block string) bool {
	first, _, _ := strings.Cut(block, "\n")
	if !limitCommandcodeStart.MatchString(strings.TrimSpace(first)) {
		return false
	}
	return limitCommandcodeNamed.MatchString(limitFlatPrefix.ReplaceAllString(limitFlat(block), ""))
}

// limitCommandcodeRow reports a row that starts omp's window-limit error row.
func limitCommandcodeRow(line string) bool {
	return limitCommandcodeStart.MatchString(line) && limitMessagePrefix(line)
}

// CreditExhausted reports the pool named by a provider credit-exhausted line
// shown as the last agent activity of screen. It applies the same activity rule
// as a quota stop (statusBlockOf): a rejection quoted by a later answer, or one
// followed by ordinary agent output, is not a stop. A screen that names no
// provider credit text reports false.
func CreditExhausted(screen string) (string, bool) {
	line, _, _, ok := statusBlockOf(screen, creditRow)
	if !ok {
		return "", false
	}
	for _, provider := range []struct {
		pool string
		line *regexp.Regexp
	}{{"anthropic-api", creditAnthropic}, {"commandcode", creditCommandcode}, {"openai-api", creditOpenAI}} {
		if provider.line.MatchString(line) {
			if provider.pool == "commandcode" && !creditCommandcodeComplete(line) {
				return "", false
			}
			return provider.pool, true
		}
	}
	return "", false
}

// creditRow reports a row that is a provider credit-exhausted rejection.
func creditRow(line string) bool {
	line = strings.TrimLeft(line, statusPrefixes)
	return creditAnthropic.MatchString(line) || creditOpenAI.MatchString(line) || creditCommandcodeRow(line)
}

func creditCommandcodeRow(line string) bool {
	if !creditCommandcodeRowStart.MatchString(line) {
		return false
	}
	return creditCommandcodePrefix(line) || creditCommandcode400.MatchString(line)
}

func creditCommandcodeComplete(text string) bool {
	text, _, _ = strings.Cut(text, "\n")
	if !creditCommandcode.MatchString(text) {
		return false
	}
	if creditCommandcode400.MatchString(text) {
		return true
	}
	flat := creditCommandcodeFlat(text)
	if flat == "youhaveinsufficientcreditstomakethisrequest" {
		// The earlier Command Code 400 renderer ended at this sentence.
		return true
	}
	if flat == "youhaveinsufficientcreditstomakethisrequest.pleasepurchasemorecreditstocontinueusingtheservice.(type=invalid_request_error" || flat == "youhaveinsufficientcreditstomakethisrequest.(type=invalid_request_error" {
		// Captured 400 screens end their row after the type name, before the
		// closing parenthesis. Keep that existing rendered form readable.
		return true
	}
	for _, message := range creditCommandcodeMessages {
		if flat == message {
			return true
		}
	}
	return false
}

var commandcodeRetryBannerStart = regexp.MustCompile(`^✘ Retry failed after \d+ attempts: `)

func commandcodeRetryBanner(line string) bool {
	return commandcodeRetryBannerStart.MatchString(line)
}

func commandcodeCompleteStatus(status string) bool {
	if creditCommandcodeRow(status) {
		return creditCommandcodeComplete(status)
	}
	return limitCommandcodeStart.MatchString(status) && limitMessageDone(status)
}

func ompCommandcodeChromeRow(line string) bool {
	return line == "Dismissed when you send your next message." || ompBriefLabelRow(line) || ompModelFooterRow(line)
}

func ompBriefLabelRow(line string) bool {
	return strings.HasPrefix(line, "📨 BRIEF:")
}

func ompModelFooterRow(line string) bool {
	if rest, ok := strings.CutPrefix(line, "π > "); ok {
		line = rest
	}
	var model string
	for _, glyph := range []string{"○", "◔", "◑", "◒", "◕", "◉", "⬢"} {
		if rest, ok := strings.CutPrefix(line, glyph+" "); ok {
			model = strings.TrimSpace(rest)
			break
		}
	}
	if model == "" {
		return false
	}
	model, _, _ = strings.Cut(model, " > ")
	for _, token := range strings.Fields(model) {
		if hasModelVersion(token) {
			return true
		}
	}
	return false
}

func hasModelVersion(word string) bool {
	hasLetter := strings.IndexFunc(word, unicode.IsLetter) >= 0
	hasDigit := strings.IndexFunc(word, func(r rune) bool { return r >= '0' && r <= '9' }) >= 0
	return hasLetter && hasDigit
}

var creditCommandcode400 = regexp.MustCompile(`(?i)^(?:⏺\s*)?(?:api error:\s*)?(?:(?:original )?error:\s*)?400\s+you have insufficient credits to make this request`)

func creditCommandcodePrefix(text string) bool {
	flat := creditCommandcodeFlat(text)
	if flat == "" {
		return false
	}
	for _, message := range creditCommandcodeMessages {
		if strings.HasPrefix(message, flat) {
			return true
		}
	}
	return false
}

func creditCommandcodeFlat(text string) string {
	text = strings.ToLower(strings.Join(strings.Fields(text), ""))
	return creditCommandcodeHeadFlat.ReplaceAllString(text, "")
}

var creditCommandcodeMessages = []string{
	"youhaveinsufficientcreditstomakethisrequest.pleasepurchasemorecreditstocontinueusingtheservice.(type=invalid_request_error)",
	"youhaveinsufficientcreditstomakethisrequest.pleasepurchasemorecreditstocontinueusingtheservice.(type=invalid_request_errorparam=bad_request)",
	"youhaveinsufficientcreditstomakethisrequest.(type=invalid_request_error",
	"youhaveinsufficientcreditstomakethisrequest.pleasepurchasemorecreditstocontinueusingtheservice.(type=rate_limit_errorparam=insufficient_quota)",
	"youhaveinsufficientcreditstomakethisrequest.(type=rate_limit_errorparam=insufficient_quota)",
}

// creditDiagnosticRow reports omp's diagnostic line under a provider
// rejection: the exact prefix it writes for the request it saved. Only a row
// after a credit status row is read as chrome (hk 4982).
func creditDiagnosticRow(line string) bool {
	_, ok := strings.CutPrefix(line, "raw-http-request=")
	return ok
}

// creditContinuationRow reports a wrapped continuation of a credit rejection:
// omp renders the error's tail ("(type=invalid_request_error",
// "Please purchase more credits…") on the next row when the message wraps.
// Ordinary output does not start with these fragments, so it still cancels.
func creditContinuationRow(line string) bool {
	line = strings.TrimLeft(line, statusPrefixes)
	lower := strings.ToLower(line)
	return strings.HasPrefix(lower, "(type=") || strings.HasPrefix(lower, "please purchase more credits") || strings.HasPrefix(lower, "purchase more credits")
}

func creditCommandcodeContinuationRow(line string) bool {
	return creditContinuationRow(line) || strings.HasPrefix(strings.ToLower(strings.TrimLeft(line, statusPrefixes)), "using the service")
}

func creditCommandcodeWrapContinues(status, line string) bool {
	return creditCommandcodePrefix(status + " " + line)
}

// limitRetryRow reports the first row of omp's retry notice under a
// window-limit row ("Retry failed after 1 attempts: Provider requested
// 5075005ms wait, exceeds retry.maxDelayMs", hk 5183).
func limitRetryRow(line string) bool {
	return strings.HasPrefix(strings.ToLower(line), "retry failed after ")
}

// The window-limit sentence and the retry notice, as limitFlat reads them. A
// wrapped row can end inside a word or a timestamp, so a continuation is
// judged on the joined text with no whitespace and no number: it must still be
// the start of the sentence. Ordinary output under an unfinished row is not.
var (
	limitMessages = func() []string {
		var out []string
		for _, window := range []string{"5-hour", "weekly", "7-day", "monthly", "daily"} {
			out = append(out, limitFlat("Error: 429 You've reached your "+window+" usage limit for your plan. Your limit resets at 2026-11-18T08:31:56.856Z. Please wait for the window to reset or upgrade your plan to continue. (type=rate_limit_error param=RATE_LIMITED)"))
		}
		return out
	}()
	limitRetryMessage = limitFlat("Retry failed after 1 attempts: Provider requested 5075005ms wait, exceeds retry.maxDelayMs")
	limitFlatNumber   = regexp.MustCompile(`\d[0-9:.\-+tz]*`)
	limitFlatPrefix   = regexp.MustCompile(`^(?:✘retryfailedafterattempts:)?⏺?(?:(?:api)?error:)?`)
)

// limitFlat lower-cases text, drops whitespace and every number or timestamp,
// and reads the curly apostrophe as the straight one.
func limitFlat(text string) string {
	text = strings.ReplaceAll(strings.ToLower(strings.Join(strings.Fields(text), "")), "’", "'")
	return limitFlatNumber.ReplaceAllString(text, "")
}

// limitMessagePrefix reports whether text, the limit row joined with its
// continuation rows, is still the start of the window-limit sentence.
func limitMessagePrefix(text string) bool {
	flat := limitFlatPrefix.ReplaceAllString(limitFlat(text), "")
	for _, message := range limitMessages {
		if strings.HasPrefix(limitFlatPrefix.ReplaceAllString(message, ""), flat) {
			return true
		}
	}
	return false
}

// limitMessageDone reports whether the joined limit row has reached its
// "(type=…)" suffix, after which no row continues it.
func limitMessageDone(status string) bool {
	flat := limitFlat(status)
	i := strings.Index(flat, "(type=")
	return i >= 0 && strings.Contains(flat[i:], ")")
}

// limitRetryContinues reports whether line begins or continues the retry
// notice already read as retry (empty before its first row).
func limitRetryContinues(retry, line string) bool {
	if retry == "" && !limitRetryRow(line) {
		return false
	}
	flat := limitFlat(retry + " " + line)
	return len(flat) <= len(limitRetryMessage) && strings.HasPrefix(limitRetryMessage, flat) && limitFlat(retry) != limitRetryMessage
}

// userTurn reports whether line starts a user turn: the prompt mark of devin,
// claude or codex followed by text. An empty prompt and the placeholders are
// promptChrome and checked first.
func userTurn(line string) bool {
	for _, mark := range []string{"❭", "❯", "›"} {
		if strings.HasPrefix(line, mark) {
			return true
		}
	}
	return false
}

// ruleLine reports a horizontal rule or box edge.
func ruleLine(line string) bool {
	return line != "" && strings.Trim(line, "─━═│┃┌┐└┘╭╮╰╯- ") == ""
}

// promptChrome reports an empty prompt or its placeholder.
func promptChrome(line string) bool {
	if line == "❯" || line == "❭" || line == "›" {
		return true
	}
	lower := strings.ToLower(line)
	for _, placeholder := range []string{"❯ ask claude", "❭ ask devin", "› ask codex"} {
		if strings.HasPrefix(lower, placeholder) {
			return true
		}
	}
	return false
}

// footerLine reports the option menu and status footer a limit screen draws,
// Devin's model footer under the composer (devinFooterRow, hk 7346), and
// Devin's working-directory row above the composer (devinCwdRow).
func footerLine(line string) bool {
	lower := strings.ToLower(line)
	for _, prefix := range []string{"choose an option:", "1. wait", "2. upgrade", "1. stop", "2. use", "swe-2", "esc to", "press enter", "select an option"} {
		if strings.HasPrefix(lower, prefix) {
			return true
		}
	}
	return devinCwdRow(line) || devinFooterRow(line)
}

// devinCwdGlyphs are the status marks Devin draws before its working directory:
// ⏺ (hk 4644) and ● (hk 4680, the screen after a free-model limit). Only these
// two are evidenced; another mark is added with a captured screen.
var devinCwdGlyphs = []string{"⏺", "●"}

// devinCwdRow reports Devin's working-directory row: one status mark, a space,
// then one path token (~/… or /…) and nothing else. Assistant output shares the
// marks, so prose on the same row is output, not chrome (hk 4680).
func devinCwdRow(line string) bool {
	for _, glyph := range devinCwdGlyphs {
		rest, ok := strings.CutPrefix(line, glyph+" ")
		if !ok {
			continue
		}
		if (strings.HasPrefix(rest, "~/") || strings.HasPrefix(rest, "/")) && !strings.ContainsAny(rest, " \t") {
			return true
		}
	}
	return false
}

// composerLabelRule reports the composer rule Devin draws with the first turn's
// text as its label ("──── Your brief is the file … ─", hk 4680). It is chrome
// only where footerLine is: after a status, never under a user turn. The label
// is user text, so the caller keeps the rule and never its label.
func composerLabelRule(line string) bool {
	return strings.HasPrefix(line, "────") && strings.HasSuffix(line, " ─")
}
