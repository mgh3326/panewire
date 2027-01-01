package fleet

import (
	"encoding/json"
	"slices"
)

// `reps compare` groups rows by profile@effort and by whether that seat is
// rated above the task's grade, so a stronger seat on lower work stands apart.
// docs/reps.md, "Comparing seats".

// aboveGradeSuffix ends the group key of rows whose seat is rated above them.
const aboveGradeSuffix = "+above_grade"

// repRepo is the repository a rep's notes name: the merge tool's rows carry it
// in notes.outcome.repo, panewire's own in notes.repo. "" when neither does.
func repRepo(r Rep) string {
	var notes struct {
		Repo    string `json:"repo"`
		Outcome struct {
			Repo string `json:"repo"`
		} `json:"outcome"`
	}
	// A field of another type leaves the others read; notes that are not JSON
	// name no repository.
	_ = json.Unmarshal([]byte(r.Notes), &notes)
	return firstNonempty(notes.Outcome.Repo, notes.Repo)
}

// repAboveGrade reports a row whose seat's catalog grade is higher than the
// task's. A row missing either grade is not above it.
func repAboveGrade(r Rep) bool {
	seat, rated := gradeOrder[r.TableGrade]
	task, graded := gradeOrder[r.Grade]
	return rated && graded && seat > task
}

// repSevere reports whether the row had a high or critical finding; known is
// false for a row that records no findings at all.
func repSevere(r Rep) (severe, known bool) {
	known = r.FindingsBySeverity != nil || r.CriticalFindings != nil || r.HighFindings != nil
	for severity, count := range r.FindingsBySeverity {
		severe = severe || count > 0 && severeRepFinding(severity)
	}
	for _, count := range []*int{r.CriticalFindings, r.HighFindings} {
		severe = severe || count != nil && *count > 0
	}
	return severe, known
}

type repGroup struct {
	above                            bool
	count, completed                 int
	rounds, blockers                 int
	roundRows, findingRows, withFind int
	mergeSeconds                     []float64
}

// record is the group as compare prints it. Each figure comes with the rows it
// rests on, and is left out when there are none.
func (g *repGroup) record() map[string]any {
	out := map[string]any{
		"count": g.count, "completed": g.completed, "rounds": g.rounds, "blockers": g.blockers,
		"above_grade":          g.above,
		"time_to_merge_s_rows": len(g.mergeSeconds),
		"mean_rounds_rows":     g.roundRows,
		"high_critical_rows":   g.findingRows,
	}
	if n := len(g.mergeSeconds); n > 0 {
		slices.Sort(g.mergeSeconds)
		out["time_to_merge_s_median"] = (g.mergeSeconds[(n-1)/2] + g.mergeSeconds[n/2]) / 2
	}
	if g.roundRows > 0 {
		out["mean_rounds"] = float64(g.rounds) / float64(g.roundRows)
	}
	if g.findingRows > 0 {
		out["high_critical_share"] = float64(g.withFind) / float64(g.findingRows)
	}
	return out
}

func compareReps(rows []Rep) map[string]map[string]any {
	groups := map[string]*repGroup{}
	for _, r := range rows {
		key, above := r.Profile+"@"+r.Effort, repAboveGrade(r)
		if above {
			key += aboveGradeSuffix
		}
		g := groups[key]
		if g == nil {
			g = &repGroup{above: above}
			groups[key] = g
		}
		g.count++
		g.blockers += r.BlockersFound
		if r.Completed != nil && *r.Completed == 1 {
			g.completed++
		}
		// Rounds 0 is a row that records none, not a job that took none.
		if r.Rounds > 0 {
			g.rounds += r.Rounds
			g.roundRows++
		}
		if r.TimeToMergeS != nil {
			g.mergeSeconds = append(g.mergeSeconds, *r.TimeToMergeS)
		}
		if severe, known := repSevere(r); known {
			g.findingRows++
			if severe {
				g.withFind++
			}
		}
	}
	out := make(map[string]map[string]any, len(groups))
	for key, g := range groups {
		out[key] = g.record()
	}
	return out
}
