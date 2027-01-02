package fleet

import (
	"cmp"
	"context"
	_ "embed"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"reflect"
	"slices"
	"strings"
	"time"

	"github.com/mgh3326/handoffkeep/client"
	"github.com/mgh3326/panewire/internal/configkeys"
)

//go:embed pool-order.json
var defaultPoolOrder []byte

// PoolPolicy is the versioned model-selection order from
// internal/fleet/pool-order.json. It encodes the operator's paid/credit pool
// order (source_doc) without embedding model IDs or grades: "free" matches
// catalog rows by (pool, model) so the SWE-2 free bucket follows quota that would be wasted,
// "credit_pools" names spend pools drawn on credit, and a subscription pool
// whose projected use at reset stays below "waste_below_projected_pct" is
// promoted to waste because the rest is lost at reset. A pool projected at or
// above "exclude_at_projected_pct" is never selected. Both default to 100
// when absent; an explicit 0 waste threshold disables projected waste.
//
// Version 3's "order" names bands, not tiers: "waste", "free", "ranked". A
// credit pool retains the free band index but sorts after free and before ranked.
// Its selection record says tier "credit" and credit pools order by expiry.
//
// "waste_risk" names when a paid pool is about to lose quota at its longest
// window's reset: the projected unused share at that reset is at least
// min_unused_pct (default 20), however far the reset is. An optional
// horizon_hours (default 0 = no limit) additionally requires the reset to
// fall within that many hours. Such a pool ranks ahead of the free seats by
// waste urgency, and its sub-daily windows refuse only when exhausted.
//
// "seats" names, per pool and task grade, the catalog row ("profile@effort",
// or "profile" for a rung-less row) that takes the pool's first place in its
// band. Without an eligible named row, the pool keeps its ordinary order.
// The ranked band orders pools by their seat's waste urgency.
//
// "unused_raise" puts one named row of a pool first, for named task grades,
// while much of an account's window would be lost soon (unused_raise.go).
type PoolPolicy struct {
	Version     int                          `json:"version"`
	SourceDoc   string                       `json:"source_doc"`
	Order       []string                     `json:"order"`
	Free        []FreeSet                    `json:"free"`
	CreditPools []string                     `json:"credit_pools"`
	WasteBelow  *float64                     `json:"waste_below_projected_pct"`
	ExcludeAt   *float64                     `json:"exclude_at_projected_pct"`
	WasteRisk   *WasteRiskPolicy             `json:"waste_risk"`
	Seats       map[string]map[string]string `json:"seats"`
	// Burn is the rate a job's expected hours are charged at, in percent of a
	// window per job-hour (headroomFor, select_headroom.go); absent rates take
	// their defaults.
	Burn *BurnPolicy `json:"burn"`
	// UnusedRaise is omitted when empty, so a policy without it compares equal
	// to the built-in order.
	UnusedRaise []UnusedRaise `json:"unused_raise,omitempty"`
	// CreditFinalDays is deprecated and has no effect.
	CreditFinalDays *float64 `json:"credit_final_days"`
	// Source is the file the policy was read from, or "built-in pool order".
	// It is not a file key.
	Source string `json:"-"`
	// DiffersFromBuiltin lists, sorted, the top-level keys whose validated
	// values differ from the built-in order when a file was named (empty when
	// equal or when no file is named). It is not a file key.
	DiffersFromBuiltin []string `json:"-"`
}

// WasteRiskPolicy holds the waste-risk override thresholds; absent fields
// take their defaults.
type WasteRiskPolicy struct {
	HorizonHours *float64 `json:"horizon_hours"`
	MinUnusedPct *float64 `json:"min_unused_pct"`
}

const (
	defaultWasteRiskHorizonHours = 0.0
	defaultWasteRiskMinUnusedPct = 20.0
)

type FreeSet struct {
	Pool   string   `json:"pool"`
	Models []string `json:"models"`
}

// poolBands are the policy order's bands (version 3). A credit pool is not a
// band of its own: it sorts after the free band.
var poolBands = []string{"waste", "free", "ranked"}

// creditTier is a credit pool's selection-record tier name. It ranks in the
// interval after the free band (PoolPolicy.tierOf).
const creditTier = "credit"

// LoadPoolPolicy loads the policy a config's [local].pool_policy names (empty:
// PANEWIRE_POOL_POLICY, then the built-in order).
func LoadPoolPolicy(path string) (PoolPolicy, error) {
	return loadPoolPolicyNamedBy(path, "[local].pool_policy")
}

// loadPoolPolicyNamedBy is LoadPoolPolicy for a path some other setting named:
// setBy is what an unreadable file's error points the operator at.
func loadPoolPolicyNamedBy(path, setBy string) (PoolPolicy, error) {
	b := defaultPoolOrder
	if path == "" {
		path, setBy = os.Getenv("PANEWIRE_POOL_POLICY"), "PANEWIRE_POOL_POLICY"
	}
	if path != "" {
		var e error
		b, e = os.ReadFile(expand(path))
		if e != nil {
			// A configured file that is missing fails closed rather than
			// falling back to the built-in order: a host that names a policy
			// file and lacks it would otherwise select under a different order
			// from the one the operator set (hk 5521: two consults refused on
			// a host whose config named /etc/panewire/pool-order.json). Say
			// which setting names it.
			return PoolPolicy{Source: path}, fmt.Errorf("pool order policy file named by %s is unreadable (create it, or unset the setting to use the built-in order): %w", setBy, e)
		}
	}
	var p PoolPolicy
	source := path
	if source == "" {
		source = "built-in pool order"
	}
	ignored, decErr := decodeConfig(b, &p)
	p.Source = source
	if decErr != nil {
		return p, decErr
	}
	configkeys.Warn(nil, source, ignored)
	// validate fills defaults in place; call it before p is copied out.
	e := p.validate()
	if e != nil || path == "" {
		return p, e
	}
	p.DiffersFromBuiltin, e = differsFromBuiltin(p)
	return p, e
}

// differsFromBuiltin returns the sorted top-level keys on which the validated
// policy p differs from the validated built-in order. Both sides are compared
// as decoded values, so key order and formatting do not count.
func differsFromBuiltin(p PoolPolicy) ([]string, error) {
	var base PoolPolicy
	if _, e := decodeConfig(defaultPoolOrder, &base); e != nil {
		return nil, e
	}
	if e := base.validate(); e != nil {
		return nil, e
	}
	mine, e := policyObject(p)
	if e != nil {
		return nil, e
	}
	theirs, e := policyObject(base)
	if e != nil {
		return nil, e
	}
	diffs := []string{}
	for key, v := range mine {
		if !reflect.DeepEqual(v, theirs[key]) {
			diffs = append(diffs, key)
		}
	}
	slices.Sort(diffs)
	return diffs, nil
}

// policyObject is a policy's file form as a generic object: every top-level
// key with the value it holds, defaults included.
func policyObject(p PoolPolicy) (map[string]any, error) {
	b, e := json.Marshal(p)
	if e != nil {
		return nil, e
	}
	var m map[string]any
	if e := json.Unmarshal(b, &m); e != nil {
		return nil, e
	}
	return m, nil
}

// validate checks a decoded pool policy and fills absent thresholds with
// their defaults. It is rerun after simulate's --policy-set overrides.
func (p *PoolPolicy) validate() error {
	if p.Version != 3 {
		return fail(exitConfig, "pool order policy version %d is unsupported; migrate to version 3 with order waste,free,ranked (a credit pool ranks in the free band) and credit_pools anthropic-api,openai-api (docs/config.md)", p.Version)
	}
	for _, band := range p.Order {
		if !slices.Contains(poolBands, band) {
			return fail(exitConfig, "unknown pool order band %q (a credit pool ranks in the free band)", band)
		}
	}
	if len(p.Order) != len(poolBands) {
		return fail(exitConfig, "pool order policy v3 order must name exactly waste,free,ranked")
	}
	for _, band := range poolBands {
		if !slices.Contains(p.Order, band) {
			return fail(exitConfig, "pool order policy missing band %q", band)
		}
	}
	for _, fs := range p.Free {
		if !validID(fs.Pool) {
			return fail(exitConfig, "invalid free pool name %q", fs.Pool)
		}
	}
	for _, pool := range p.CreditPools {
		if !validID(pool) {
			return fail(exitConfig, "invalid credit pool name %q", pool)
		}
	}
	for _, x := range []**float64{&p.WasteBelow, &p.ExcludeAt} {
		if *x == nil {
			v := 100.0
			*x = &v
		}
	}
	if *p.WasteBelow < 0 || *p.ExcludeAt <= 0 || *p.WasteBelow > *p.ExcludeAt {
		return fail(exitConfig, "invalid projected-at-reset thresholds")
	}
	if p.CreditFinalDays != nil && (!finite(*p.CreditFinalDays) || *p.CreditFinalDays < 0) {
		return fail(exitConfig, "invalid credit_final_days")
	}
	for pool, bySeat := range p.Seats {
		if !validID(pool) {
			return fail(exitConfig, "invalid seats pool name %q", pool)
		}
		for g, seat := range bySeat {
			if _, ok := gradeOrder[g]; !ok {
				return fail(exitConfig, "seats for pool %q name unknown grade %q", pool, g)
			}
			profile, effort, hasEffort := strings.Cut(seat, "@")
			if !validID(profile) || hasEffort && (effort == "" || rankEffort(effort) == len(effortRank)) {
				return fail(exitConfig, "seats for pool %q grade %s: %q is not profile or profile@effort with a known effort", pool, g, seat)
			}
		}
	}
	if err := p.validateUnusedRaise(); err != nil {
		return err
	}
	if p.WasteRisk == nil {
		p.WasteRisk = &WasteRiskPolicy{}
	}
	if p.WasteRisk.HorizonHours == nil {
		v := defaultWasteRiskHorizonHours
		p.WasteRisk.HorizonHours = &v
	}
	if p.WasteRisk.MinUnusedPct == nil {
		v := defaultWasteRiskMinUnusedPct
		p.WasteRisk.MinUnusedPct = &v
	}
	if h, m := *p.WasteRisk.HorizonHours, *p.WasteRisk.MinUnusedPct; !finite(h) || !finite(m) || h < 0 || m < 0 || m > 100 {
		return fail(exitConfig, "invalid waste_risk thresholds")
	}
	if p.Burn != nil {
		for _, x := range []*float64{p.Burn.ShortPctPerH, p.Burn.LongPctPerH} {
			if x != nil && (!finite(*x) || *x < 0) {
				return fail(exitConfig, "invalid burn rates")
			}
		}
	}
	return nil
}

func finite(x float64) bool { return !math.IsNaN(x) && !math.IsInf(x, 0) }
func (a *App) poolPolicy() (PoolPolicy, error) {
	p, err := LoadPoolPolicy(str(a.Config.Local, "pool_policy"))
	if err == nil && p.CreditFinalDays != nil {
		a.warn("credit_final_days is deprecated and has no effect")
	}
	// Selection calls poolPolicy several times; the drift warning is once per App.
	if err == nil && len(p.DiffersFromBuiltin) > 0 {
		if a.warned == nil {
			a.warned = map[string]bool{}
		}
		if !a.warned["pool_policy_differs"] {
			a.warned["pool_policy_differs"] = true
			a.warn("pool policy file %s differs from the built-in pool order in: %s; unset [local].pool_policy (or PANEWIRE_POOL_POLICY) to use the built-in order", p.Source, strings.Join(p.DiffersFromBuiltin, ", "))
		}
	}
	return p, err
}

// StatusPoolPolicy is the pool order a status reader uses: the one this App's
// operator config applies ([local].pool_policy, then PANEWIRE_POOL_POLICY,
// then built-in), the same one selection uses.
func (a *App) StatusPoolPolicy() (PoolPolicy, error) { return a.poolPolicy() }

// StatusPoolPolicy is the pool order the operator config applies without an
// App: [local].pool_policy, then PANEWIRE_POOL_POLICY, then the built-in order.
// `quota status` and the fleet status snapshot use it so a band is not
// computed under a different tier order from a spawn.
func StatusPoolPolicy() (PoolPolicy, error) {
	c, err := LoadConfig(configPath(io.Discard))
	if err != nil {
		return PoolPolicy{}, err
	}
	return LoadPoolPolicy(str(c.Local, "pool_policy"))
}

// selCand is one profile/rung/account choice. Static refusals have no account.
// Reason records a drop; Tier and TierName record its quota-policy rank.
type selCand struct {
	row       CatalogRow
	seat      *Seat
	seatName  string
	tier      int
	tierName  string
	blocking  *float64
	projected *float64
	urgency   *float64
	resetHrs  *float64
	reason    string
	// policySeat marks the row the pool policy names as its seat
	// for the task's grade (PoolPolicy.isSeat).
	policySeat bool
	// raise is the unused_raise entry naming this row for the request, and
	// raisedOver what the ordering that moved it recorded; nil when it did not.
	raise      *UnusedRaise
	raisedOver *raisedFrom
	// cap names the [quota].pool_max_concurrent key that dropped the
	// candidate: its catalog pool, or the reserved devin-free key for a
	// SWE-2 free rung.
	cap       string
	capLive   int
	capLimit  int
	outcome   string
	judgments []quotaJudgment
	// exhausted marks a free rung whose account projection reaches the
	// exclusion threshold: only an admit on a free bucket may keep it.
	exhausted bool
	// risk marks a paid pool at waste risk (PoolPolicy.wasteRisk); unused is
	// its projected unused share at the longest window's reset.
	risk   bool
	unused *float64
	// atCutoff marks a paid pool whose reading of some window is at or above
	// its admission cutoff (cutoff, from admissionPolicy.pool): admission would
	// refuse it, so it ranks behind every pool that has room
	// (at_admission_cutoff). It stays a candidate, because the reading may be
	// stale and admission remains the authority.
	atCutoff bool
	cutoff   float64
	// creditPool identifies a prepaid pool; credit records its expiry reading.
	creditPool  bool
	credit      *creditFinal
	staleCredit bool
	creditSince time.Time
	// usdUrgency is a credit pool's dollars at risk per hour until expiry;
	// nil for a credit entry without a dollar balance.
	usdUrgency *float64
	// creditLeft marks a fresh credit balance above zero; stale readings do not
	// push a paced subscription behind credit.
	creditLeft bool
	// longProj is the pool's projection at reset over windows of a day or
	// more; sub-daily windows never rank a pool.
	longProj *float64
	// paced marks a subscription pool on pace to use up its longest window
	// by that window's reset (PoolPolicy.paced); behindCredit records that
	// orderSelCands ranked it behind credit because a credit pool with a
	// balance was a candidate.
	paced        bool
	behindCredit bool
	// wasteGroup names the metering group this rung's pacing and waste were
	// judged on, for a pool that publishes only group windows; empty for every
	// other pool.
	wasteGroup string
	accountKey string
	// sameFamily marks a reviewer or consult seat of the author's (asker's)
	// own family. It is a tie-break key only (compareCands), after band and quota room.
	sameFamily bool
	host       string
	hosts      []selHost
	holders    []selHost
	code       string
	// measuredAt is the shared reading's measurement time and stale marks it
	// past its freshness window, so a quota drop can name the evidence's age.
	measuredAt time.Time
	// windows are the account reading's windows as measured, for the plan.
	windows viewWindows
	// announced is the announced quota reset the reading was ranked by.
	announced   *AnnouncedResetRef
	stale       bool
	ignoreGrade bool
	// shadowRequestFiltered marks a pool hold that masked a request-level
	// static refusal. The shadow must omit that rung like any other request
	// filter even though cooling supplied its live refusal reason.
	shadowRequestFiltered bool
	// headroom is the candidate's fit against the job's expected hours (the
	// headroom key, select_headroom.go); nil when the job has no expected time.
	headroom *headroomFit
}

// evidenceHost names the host an account-bound candidate was judged through:
// the first placeable holder, else the first host that can measure the
// account. A dropped row has no chosen host, but a quota drop still names
// whose account reading decided it.
func (c *selCand) evidenceHost() string {
	for _, hs := range [][]selHost{c.hosts, c.holders} {
		if len(hs) > 0 {
			return hs[0].name
		}
	}
	return ""
}

type selPlan struct {
	policy   PoolPolicy
	order    []string
	req      selReq
	cands    []*selCand
	ranked   []*selCand // tiered candidates in rank order
	chosen   *selCand
	degraded []string
	// policyBandSeats preserves the non-ranked seats before admission can refresh quota.
	policyBandSeats map[*selCand]bool
	// poolCaps is [quota].pool_max_concurrent as this selection read it; the
	// refusal names the caps that dropped candidates.
	poolCaps map[string]int
	// excludedBindings retains account holders whose otherwise eligible host
	// was removed only by --exclude-host or the hub's not-accepting verdict.
	excludedBindings map[string]map[string]map[string]bool
	at               time.Time
	// routeRefusal names the role refusal (role_no_candidate,
	// role_exhausted_wait, role_exhausted_escalate) when routing ended the
	// selection; before is the role's own exhausted attempt when this plan
	// is its downgrade_to retry.
	routeRefusal string
	before       *selPlan
	outcome      string
	// roleSkips names the consult families skipped role_effort_unplaced;
	// escalation records a chosen rung above the role effort;
	// familyEffort records a chosen rung whose role effort family_effort set.
	roleSkips    []map[string]any
	escalation   map[string]any
	familyEffort map[string]any
	// hosts explains host-first admission per host (host_fit.go); capsGap
	// names required caps no usable host declares, for the refusal text.
	hosts   []hostTrace
	capsGap string
	// repo is the spawn's repository key, named in a host-side refusal.
	repo string
	// creditMissing names credit pools whose entry records no dollars, logged
	// once per plan so the operator knows to record them.
	creditMissing []string
	// burnRate resolves the rate a candidate's window is charged at from the
	// pool's observation history (select_burn.go). A plan built without
	// admission inputs (a unit test) leaves it nil and the policy defaults
	// apply.
	burnRate       func(pool string, window time.Duration) burnRate
	admPolicy      admissionPolicy
	runningJobs    map[string]string
	runningJobsErr error
	// accountCredit maps an account key to when the hub read a provider
	// credit rejection on it (FleetSnapshot.AccountCreditExhausted plus the
	// hub's durable mark read, hk 5138). A commandcode candidate on that
	// account is dropped credit_exhausted until the mark lifts, as a
	// 7d-exhausted account is. accountMarksUnknown marks a configured mark
	// read that failed: commandcode accounts are refused credit_mark_unknown.
	accountCredit       map[string]time.Time
	accountMarksUnknown bool
}

// mergeAccountCredit adds marks to the plan, keeping the later (current)
// episode for an account present in both sources. A cached snapshot can hold
// an episode a fresh read has superseded; the newest mark is the one a balance
// must postdate to lift it.
func (p *selPlan) mergeAccountCredit(marks map[string]time.Time) {
	if len(marks) == 0 {
		return
	}
	if p.accountCredit == nil {
		p.accountCredit = map[string]time.Time{}
	}
	for account, at := range marks {
		if prior, held := p.accountCredit[account]; !held || at.After(prior) {
			p.accountCredit[account] = at
		}
	}
}

// poolCutoff is the used percentage at which admission refuses a pool. It
// reads admissionPolicy.cutoff, the function the verdict reads, so selection never
// keeps a second copy of the 90/99 defaults.
func (p *selPlan) poolCutoff(pool string) float64 {
	return p.admPolicy.cutoff(pool, p.at)
}

func (p *selPlan) runningJob(accountKey string) string {
	if p.runningJobs == nil {
		return ""
	}
	return p.runningJobs[accountKey]
}

type selReq struct {
	work            *workSelection
	workAmbiguous   bool
	grade           string
	designSession   bool
	t               string
	role            string
	tags            []string
	effort          string
	allowEscalation bool
	authorFamily    string
	excludeFamilies []string
	// consultFallbackFamily is the automatically excluded asker family. If no
	// other-family seat is admitted, selection retries once with this family
	// restored and records that fallback in the consult stamp.
	consultFallbackFamily     string
	consultFamilyFallbackUsed bool
	consultOnlyFamily         string
	// excludeProfiles drops candidates by seat profile. A consult respawn
	// names the profile that failed so the next eligible seat is chosen.
	excludeProfiles  []string
	urgency          string
	urgencySource    string
	excludeHarnesses []string
	// excludePools drops candidates of those quota pools (--exclude-pool).
	excludePools []string
	harness      string
	// creditAt judges credit expiry as of this time instead of the plan's
	// clock (`plan --credit-at`, read-only); zero means the plan's clock.
	creditAt time.Time
	// route is the role routing decision (routing.go); nil filters nothing.
	route *routing
	// e6Arm is the experiment marker a hub submission carried; empty reads
	// the environment, as every local selection does.
	e6Arm string
	// e6ArmLocked marks a spawn whose marker is already authoritative (a hub
	// submission or a node-delivered spawn): empty stays empty.
	e6ArmLocked bool
	// gradeSource is where a consult asker's grade came from (flag, task or
	// without_task); usedFloor and fallback are set on a consult fallback retry
	// (consult_floor.go).
	gradeSource string
	usedFloor   string
	fallback    string
	// expected is the task's expected duration (headroom key); expectedUnreadable
	// marks a task value that did not parse, which leaves the key off.
	expected           time.Duration
	expectedUnreadable bool
	// automaticImplementer marks a request that chooses the seat of an
	// implementer the way `-m auto` does; only such a request can be raised.
	automaticImplementer bool
}

// effortRank orders rung efforts cheap-first; an empty effort is the catalog's
// default rung and ranks before named rungs.
var effortRank = map[string]int{"": 0, "low": 1, "medium": 2, "high": 3, "xhigh": 4, "max": 5, "ultra": 6}

func rankEffort(e string) int {
	if n, ok := effortRank[e]; ok {
		return n
	}
	return len(effortRank)
}

// rowLaunchEffort is the effort a catalog row launches at. A rung-less row
// ("") is the profile's default rung: admission resolves it to the profile's
// declared default effort (quotaRequest falls back to seat.Effort), so a
// role's min_effort floor judges that effort rather than the catalog's
// rank-0 default.
func (a *App) rowLaunchEffort(row CatalogRow) string {
	if row.Effort != "" {
		return row.Effort
	}
	return a.Policy.Profiles[row.Profile].Effort
}

// seatRoles resolves the role list a seat admits for one catalog effort,
// mirroring Seat.Check's rung lookup. A missing rung is a refusal.
func (s Seat) seatRoles(effort string) ([]string, bool) {
	if len(s.Rungs) == 0 {
		return s.Roles, true
	}
	r, ok := s.Rungs[effort]
	if !ok {
		return nil, false
	}
	return r.Roles, true
}
func (s Seat) seatE6(effort string) bool {
	e6 := s.E6
	if len(s.Rungs) > 0 {
		if r, ok := s.Rungs[effort]; ok && r.E6 != nil {
			e6 = *r.E6
		}
	}
	return e6
}

// seatFor picks the seat alias that should launch one catalog rung. Seat
// candidates share the rung's catalog profile as their canon; an exact
// name match wins, then the lexically smallest alias. Role, rung, pinned
// effort, author-family and E6 rules mirror Seat.Check.
func (a *App) seatFor(row CatalogRow, req selReq) (string, *Seat, string) {
	var names []string
	for name, seat := range a.Policy.Profiles {
		if seat.Canon == row.Profile {
			names = append(names, name)
		}
	}
	if len(names) == 0 {
		return "", nil, "no_seat"
	}
	slices.Sort(names)
	if exact, ok := a.Policy.Profiles[row.Profile]; ok && row.Effort == "" && exact.Canon == row.Profile && (exact.needsEffort() || exact.Effort != "") {
		// The profile's own seat launches it at a declared rung, so an alias
		// seat cannot stand in for the rung-less default row.
		return "", nil, "effort_empty"
	}
	if i := slices.Index(names, row.Profile); i > 0 {
		names = append([]string{row.Profile}, slices.Concat(names[:i], names[i+1:])...)
	}
	firstReason := ""
	for _, name := range names {
		seat := a.Policy.Profiles[name]
		reason := ""
		if !req.route.admitsSeat(seat, row.ModelID) {
			reason = "role_filtered"
		} else if slices.Contains(req.excludeHarnesses, seat.Kind) {
			reason = "harness_launch_proof_failed"
		} else if req.harness != "" && seat.Kind != req.harness {
			reason = "harness_filtered"
		} else if row.Effort != "" && seat.Route != "" {
			// A routed harness runs at its own default; it has no named rung.
			reason = "seat_rung"
		} else if row.Effort == "" && (seat.needsEffort() || seat.Effort != "") {
			// A rung-less row is the profile's default rung. A seat whose
			// launcher needs an effort, or that launches at its own default
			// rung, cannot represent it.
			reason = "effort_empty"
		} else if seat.Pin && seat.Effort != row.Effort {
			reason = "effort_mismatch"
		} else if roles, ok := seat.seatRoles(row.Effort); !ok {
			reason = "seat_rung"
		} else if req.work.active() && !req.allowEscalation && seat.closesGate(row.Gate) {
			// A launch alias with its own gate, standing in for a listed
			// profile the work list opened (workSelection.opensGate).
			reason = "gate_class"
		} else {
			switch {
			case slices.Contains(req.excludeProfiles, name) || slices.Contains(req.excludeProfiles, seat.Canon):
				reason = "profile_excluded"
			case slices.Contains(req.excludeFamilies, seat.Family):
				reason = "family_excluded"
			case req.consultOnlyFamily != "" && seat.Family != req.consultOnlyFamily:
				reason = "family_excluded"
			case req.route.top() && !req.route.sameFamilyOK() && req.authorFamily != "" && seat.Family == req.authorFamily && !(req.route.role == "consult" && req.consultFamilyFallbackUsed):
				// Consult family_rule not_author: the hard drop of the asker's
				// family. Under prefer_other (or unset) the family is only a
				// tie-break (compareCands), as for a reviewer (hk 5917).
				reason = "family_excluded"
			case !slices.Contains(roles, req.role):
				reason = "seat_role"
			case req.role == "reviewer" && !req.route.sameFamilyOK() && req.authorFamily == "":
				reason = "author_family_unreadable"
			case req.role == "reviewer" && !req.route.sameFamilyOK() && seat.Family == req.authorFamily:
				// not_author: the hard drop. Under prefer_other the family is
				// only a tie-break (compareCands), and an unreadable author
				// family is recorded as degraded, not dropped.
				reason = "family_excluded"
			case seat.seatE6(row.Effort) && a.e6Arm(req.e6Arm, req.e6ArmLocked) != seat.Canon+"@"+row.Effort:
				reason = "e6_marker"
			}
		}
		if reason == "" {
			return name, &seat, ""
		}
		if firstReason == "" {
			firstReason = reason
		}
	}
	return "", nil, firstReason
}

func (p PoolPolicy) isFree(row CatalogRow) bool {
	for _, fs := range p.Free {
		if fs.Pool == row.Pool && (len(fs.Models) == 0 || slices.Contains(fs.Models, row.ModelID)) {
			return true
		}
	}
	return false
}

// isSeat reports that the policy names row as its pool's seat for a task of the
// given grade. The seat takes the pool's first place in its band.
func (p PoolPolicy) isSeat(row CatalogRow, grade string) bool {
	want := p.Seats[row.Pool][grade]
	if want == "" {
		return false
	}
	if row.Effort != "" {
		return want == row.Profile+"@"+row.Effort
	}
	return want == row.Profile
}

func (p PoolPolicy) isCredit(pool string) bool {
	return slices.Contains(p.CreditPools, pool)
}

// tierOf assigns a tier from this account's view and the pool policy. A credit
// pool uses the free band index and keeps its own record name. Cross-candidate
// ordering belongs to orderSelCands, not tier assignment.
func (p PoolPolicy) tierOf(row CatalogRow, order []string, v PoolView) (string, int) {
	if p.isFree(row) {
		return "free", slices.Index(order, "free")
	}
	if v.Class == "exclude" {
		return "", -1
	}
	if p.isCredit(row.Pool) || v.Class == "credit" {
		return creditTier, slices.Index(order, "free")
	}
	if v.Status != "ok" || v.Stale || v.Class != "spend" {
		return "", -1
	}
	tier := "ranked"
	long := longProjection(v)
	legacyWaste := long == nil && !v.windowObserved && v.Waste != nil && *v.Waste
	if v.Announced.under() || long != nil && *long < *p.WasteBelow || legacyWaste {
		tier = "waste"
	}
	return tier, slices.Index(order, tier)
}

// longProjection returns the longest window projection. Legacy views without
// window data can derive it from urgency and reset hours, or use Projected
// when no sub-daily reading exists. Sub-daily windows never rank a pool or group.
func longProjection(v PoolView) *float64 {
	if v.RankProjected != nil {
		return v.RankProjected
	}
	if v.Urgency != nil && v.ResetHours != nil {
		x := 100 - *v.Urgency**v.ResetHours
		return &x
	}
	if !v.windowObserved && v.ShortUsed == nil {
		return v.Projected
	}
	return nil
}

// paced reports a subscription pool on pace to use up its longest window by
// that window's reset (credit pacing, decision/2026-11-04/pool-order-owner):
// that quota will be spent anyway, so a credit pool with a balance takes the
// work first. Free seats, credit pools and pools at waste risk are never
// paced. There is no threshold beyond "used up": 100%.
func (p PoolPolicy) paced(row CatalogRow, free, risk bool, v PoolView) bool {
	if free || risk || p.isCredit(row.Pool) || v.Class == "credit" {
		return false
	}
	long := longProjection(v)
	return long != nil && *long >= 100
}

// wasteRisk reports whether a paid pool is about to lose quota: its longest
// window's (a day or more) projected unused share at reset is at least the
// policy minimum and, when the policy sets a horizon above 0, that reset
// falls within it. A standing reset on or under the line bypasses the
// minimum and the first 5% waiting period. The unused
// share is (100 − projected) of that window, i.e. waste urgency × hours to
// reset. Free seats and credit pools are never at waste risk: a credit pool is
// ordered by its expiry inside the credit band (selPlan.classify), and a pool
// without a readable ok spend status, or whose longest window cannot be
// paced, is not either. The returned share is set whenever it is readable.
func (p PoolPolicy) wasteRisk(row CatalogRow, free bool, v PoolView, ok bool) (bool, *float64) {
	if !ok || v.Urgency == nil || v.ResetHours == nil || *v.ResetHours <= 0 {
		return false, nil
	}
	unused := *v.Urgency * *v.ResetHours
	if free || p.isCredit(row.Pool) || v.Status != "ok" || v.Stale || v.Class != "spend" {
		return false, &unused
	}
	wr := p.WasteRisk
	if h := *wr.HorizonHours; h > 0 && *v.ResetHours > h {
		return false, &unused
	}
	// Zero unused meets a zero minimum, but an over-line pool must stay
	// paced and eligible until a measured window runs out.
	if v.Announced != nil && v.Announced.Pace == "over" {
		return false, &unused
	}
	if v.RankEarly && !v.Announced.under() {
		return false, &unused
	}
	return v.Announced.under() || unused >= *wr.MinUnusedPct, &unused
}

// exhaustReason names why a non-free candidate's pool excludes it, or "".
// Only a window already used up excludes a pool: a sub-daily window or the
// blocking share at or above 100%. A pool merely on pace to use up its
// longest window stays a candidate and ranks behind credit (paced, credit
// pacing); sub-daily windows never project. A waste-risk pool is also
// excluded once its longest window projects to the exclusion threshold.
func (p PoolPolicy) exhaustReason(v PoolView, risk bool) string {
	if v.ShortUsed != nil && *v.ShortUsed >= 100 || v.Blocking != nil && *v.Blocking >= 100 {
		return "window_exhausted"
	}
	if !risk || v.Announced.under() {
		return ""
	}
	if long := firstPct(v.WorstLongProjected, longProjection(v)); long != nil && *long >= *p.ExcludeAt {
		return "projected_exhaust"
	}
	return ""
}

// Urgency values and the sources a resolved urgency can come from.
const (
	urgencyNormal = "normal"
	urgencyUrgent = "urgent"
)

// urgentPriorities are the hk task priorities that make a spawn urgent when
// --urgency is omitted (policy/quota-stop: urgent_priorities [1, 2]).
var urgentPriorities = []int{1, 2}

// UrgentTaskPriority reports whether an hk task priority is one of the urgent
// ones. The hub's long-parked owner notice uses the same set (hk 4662).
func UrgentTaskPriority(priority int) bool { return slices.Contains(urgentPriorities, priority) }

// UrgencyFlag reports what an explicit --urgency flag decides: urgent (true) or
// normal (false). explicit is false for an empty flag, where the bound task's
// priority decides, exactly as resolveUrgency reads it (hk 4662).
func UrgencyFlag(flag string) (urgent bool, explicit bool) {
	switch flag {
	case urgencyUrgent:
		return true, true
	case urgencyNormal:
		return false, true
	}
	return false, false
}

// resolveUrgency applies the explicit flag first, then the bound task's hk
// priority, then the normal default. The returned source names which won.
func resolveUrgency(flag string, task client.Task) (string, string) {
	if flag != "" {
		return flag, "flag"
	}
	if UrgentTaskPriority(task.Priority) {
		return urgencyUrgent, "task-priority"
	}
	return urgencyNormal, "default"
}

// selHost is one spawn host as the presence rule sees it.
type selHost struct {
	name     string
	local    bool
	cfg      map[string]any
	presence string
	awake    bool
	wakeable bool
	eligible bool
	excluded bool
	// excludedByFlag is the explicit --exclude-host filter; host pins and
	// static host exclusions have their own refusal semantics.
	excludedByFlag bool
	// restricted marks a host excluded only by --host or --exclude-host.
	// It is never placed or gated, but it may still measure an account it
	// holds: the reading belongs to the account, so a restricted spawn
	// judges the same evidence as the unrestricted plan.
	restricted bool
	load       *float64
	score      *float64
	// decided marks the host the hub's placement named (HostView.Decided).
	decided bool
	// below and floorValue are the free-floor ranking key (host_fit.go,
	// floorOrder): below is the hub's verdict that the host's free fraction is
	// under the floor, floorValue the host's score (free times power less the
	// jobs decided onto it), or free times power when it has no score.
	below      bool
	floorValue float64
	// over marks a host at or above its load threshold (local
	// max_load_ratio, else placement.load_threshold); it ranks last among
	// awake hosts. fit names why the host cannot take this work at all
	// (host_fit.go), "" when it can.
	over bool
	fit  string
	// The fields below are read only by the shadow comparison
	// (placement_shadow.go); no live decision uses them. view is the hub's
	// reading of this host (nil when it sent none), local5 the local load5 per
	// core, guard the local max_load_ratio, memExcluded marks a remote host
	// dropped only by the hub's memory admission floor (the live selection
	// reads it too), memOnly marks a host, local or remote, whose hub refusal
	// is memory pressure alone (the pressure arm reads it), and fitNoMem is
	// what fit would be without that refusal.
	view        *HostView
	local5      *float64
	guard       *float64
	memExcluded bool
	memOnly     bool
	fitNoMem    string
	// slotFull marks a host the hub reported slot-full and hubHosts left out of
	// the host list, so it has no view.
	slotFull bool
	// probeFailed maps each capability whose probe the hub reports failed to
	// its probe_failed detail (capability_probe.go); nil when none failed.
	probeFailed map[string]string
}

// selPresence snapshots eligible hosts and their current account bindings for
// one selection round. Account reads and bounded refreshes are cached by key.
type selPresence struct {
	a              *App
	hub            map[string]HostView
	presErr        bool
	presence       []PresenceRecord
	accounts       map[string]SharedAccount
	hosts          []selHost
	presTTL        time.Duration
	now            time.Time
	degraded       []string
	refreshed      map[string]accountRefresh
	refreshPending bool
	quotaUnread    bool
	// unreachable names hosts a refresh could not reach this round;
	// host-first admission skips them (a holder that completed a refresh is
	// known reachable, one that failed is not).
	unreachable map[string]string
	// ready is each host's readiness from the hub (readiness.go); a host not
	// in it is unknown and never dropped by a readiness check. repo, brief
	// and toolchains describe what this spawn needs of a host. drops records
	// every (host, profile) pair the filter removed before ranking.
	ready readinessView
	drops []readinessDrop
	// burn is each pool's burn measurement for this round (select_burn.go), so
	// one plan reads a pool's history once however many candidates it has.
	burn map[string]burnRates
}

func (a *App) newSelPresence(ctx context.Context, s Spawn, req selReq) *selPresence {
	required := req.tags
	sp := &selPresence{a: a, now: a.Now(), presTTL: a.placementTTL("presence_ttl_s", 86400), accounts: map[string]SharedAccount{}, refreshed: map[string]accountRefresh{}, unreachable: map[string]string{}, burn: map[string]burnRates{}}
	sp.hub, sp.degraded = a.hostViews(ctx, s.CWD)
	sp.ready = a.newReadinessView(ctx, s.CWD)
	if a.Source == nil {
		sp.presErr = true
		sp.degraded = append(sp.degraded, "presence_unavailable")
	} else if records, e := a.Source.Presence(ctx); e != nil {
		sp.presErr = true
		sp.degraded = append(sp.degraded, "presence_degraded")
	} else {
		sp.presence = records
	}
	machine := a.machine()
	excluded, _ := a.excludedHostNames(s.ExcludeHosts)
	threshold := a.loadThreshold()
	// A consult has no grade, whatever the task title says; the
	// placement plan clears it the same way (placeAuto, planHosts).
	grade := req.grade
	if req.route.top() {
		grade = ""
	}
	add := func(name string, cfg map[string]any, local bool) {
		h := selHost{name: name, local: local, cfg: cfg, presence: firstNonempty(str(cfg, "presence_id"), name)}
		if local {
			h.presence = firstNonempty(str(cfg, "presence_id"), machine)
			h.awake = true
			h.load = a.localLoad(ctx)
			h.local5 = h.load
			if hv, reported := reportedHostView(sp.hub, name); reported {
				h.score, h.decided = hv.Score, hv.Decided
				h.view = &hv
				h.below, h.floorValue = floorKey(hv.Signals, hv.Score)
			}
			if !boolean(cfg, "spawn", true) {
				h.excluded = true
			}
		} else {
			h.wakeable = str(cfg, "wake") == "panewire"
			if hv, reported := reportedHostView(sp.hub, name); reported {
				h.awake = hv.Connected
				h.load, h.score, h.decided = hv.LoadRatio, hv.Score, hv.Decided
				h.view = &hv
				h.below, h.floorValue = floorKey(hv.Signals, hv.Score)
				if strings.Contains(hv.Reason, "not_accepting") {
					h.excluded = true
					h.memExcluded = onlyMemoryNotAccepting(hv.Reason)
				}
			} else {
				h.awake = !h.wakeable || sp.hub == nil
			}
		}
		h.excludedByFlag = slices.Contains(excluded, name)
		if h.excludedByFlag || s.Host != "" && s.Host != "auto" && s.Host != name && !(local && s.Host == "local") {
			h.restricted = !h.excluded
			h.excluded = true
			h.memExcluded = false
		}
		// The same pressure rule as the placement plan: the local
		// max_load_ratio guard (an unreadable load counts as pressured),
		// then the fleet load threshold for every host.
		if maxRatio, guard := number(cfg, "max_load_ratio"); local && guard && (h.load == nil || *h.load >= maxRatio) {
			h.over = true
		}
		if maxRatio, guard := number(cfg, "max_load_ratio"); local && guard {
			h.guard = &maxRatio
		}
		if h.load != nil && *h.load >= threshold {
			h.over = true
		}
		h.probeFailed = probeFailures(sp.hub[name].Reason)
		missing := missingCaps(cfg, required, h.probeFailed)
		refusal := roleRefusal(cfg, req.role, grade)
		h.eligible = len(missing) == 0 && refusal == ""
		h.slotFull = a.fleetLog != nil && a.fleetLog.slotFull[name]
		fit := func(excluded bool) string {
			switch {
			case excluded:
				return "excluded"
			case len(missing) > 0:
				return capsOutcome("missing_caps:"+strings.Join(missing, ","), cfg, missing, h.probeFailed)
			case refusal != "":
				return refusal
			case !h.awake && !h.wakeable:
				return "disconnected"
			}
			return ""
		}
		// A local host has no hub exclusion to set memExcluded, so its memory-only
		// refusal is read from the hub's reason; a host cut by config or a flag
		// is not judged on memory alone.
		h.memOnly = h.memExcluded || local && !h.excluded && h.view != nil && onlyMemoryNotAccepting(h.view.Reason)
		h.fit = fit(h.excluded)
		if h.memOnly {
			h.fitNoMem = fit(false)
		}
		sp.hosts = append(sp.hosts, h)
	}
	add(machine, a.Config.Local, true)
	names := slices.Clone(a.Config.HostOrder)
	var extra []string
	for name := range a.Config.Hosts {
		if !slices.Contains(names, name) {
			extra = append(extra, name)
		}
	}
	slices.Sort(extra)
	for _, name := range append(names, extra...) {
		add(name, a.Config.Hosts[name], false)
	}
	return sp
}

// selectProfile runs automatic model selection when -m is omitted or "auto":
// the bench catalog's live rungs are filtered to the task's grade, admission
// gate, role and effort constraints. Eligible hosts are ranked first, then
// their own accounts and rungs are ordered by the versioned pool policy and
// admitted through the existing quota gate. The first admitted pair wins.
// Every row's outcome is recorded. See docs/placement.md.
//
// The tier order is the policy order for every urgency (pool-order.json;
// panewire owns it, decision/2026-11-04/pool-order-owner): paid pools at
// waste risk, waste, free, credit, ranked, then pools on pace to
// use up their longest window when a credit pool with a balance is a
// candidate. Inside a tier the lowest grade that satisfies the task
// wins, then the pool with the higher waste urgency — the unused projected
// share per hour until its longest window's reset; a pool whose reset can be
// paced always ranks ahead of one whose cannot — then the smaller effort.
// Sub-daily windows (e.g. 5h) never rank a pool; they gate admission only.
// A pool whose reset cannot be paced ranks by its projected use at reset. A
// pool with a window already used up is never a candidate.
func (a *App) selectProfile(ctx context.Context, s Spawn) (*selPlan, error) {
	if a.Quota == nil {
		return nil, fail(exitConfig, "POLICY_UNAVAILABLE: selection needs the quota catalog")
	}
	req := selReq{t: s.T, role: s.Role, designSession: a.designSessionLane(s.Parent), effort: s.Effort, allowEscalation: s.AllowEscalation, authorFamily: s.ParentFamily, excludeHarnesses: s.failedHarnesses, e6Arm: s.E6Arm, e6ArmLocked: s.e6ArmLocked}
	tags, e := parseTags(s.Tags)
	if e != nil {
		return nil, e
	}
	req.tags = tags
	if req.excludePools, e = parsePools(s.ExcludePools); e != nil {
		return nil, e
	}
	task, _, e := a.taskPrecheck(ctx, s)
	if e != nil {
		return nil, e
	}
	if req.route, e = a.routeFor(ctx, s.Role, s.RoutingRole); e != nil {
		return nil, e
	}
	if s.Grade != "" {
		req.grade, req.gradeSource = s.Grade, "flag"
	} else if m := taskMarker.FindStringSubmatch(task.Title); m != nil {
		req.grade, req.gradeSource = strings.ToUpper(m[1]), "task"
		if strings.ToUpper(m[2]) != s.T {
			return nil, fail(exitSeatRefused, "task scale does not match --t")
		}
	} else if !req.route.top() {
		return nil, fail(exitSeatRefused, "auto selection needs a readable task grade")
	} else {
		req.gradeSource = "without_task"
	}
	if _, ok := gradeOrder[req.grade]; !ok && !req.route.top() {
		return nil, fail(exitSeatRefused, "unreadable task grade %q", req.grade)
	}
	if s.Role == "implementer" && req.route.role == s.Role {
		name, ambiguous := titleWork(task.Title)
		req.workAmbiguous = ambiguous
		req.work = a.resolveWork(name, req.route)
	}
	req.automaticImplementer = s.Role == "implementer" && req.route.role == s.Role && !s.isLadderStep()
	req.urgency, req.urgencySource = resolveUrgency(s.Urgency, task)
	req.expected, req.expectedUnreadable = taskExpected(task)
	return a.selectFor(ctx, s, req)
}

// selectFor ranks and admits the catalog rungs for a resolved request. It is
// the selection core shared by spawn and `panewire plan`: it reads the catalog,
// account observations, presence and quota gates, and writes no job state.
// ranksFamily reports that the request ranks an other-family seat ahead of a
// same-family one on a tie: the reviewer and consult roles (family_rule).
func (req selReq) ranksFamily() bool { return req.role == "reviewer" || req.route.top() }

func (a *App) selectFor(ctx context.Context, s Spawn, req selReq) (*selPlan, error) {
	req.excludeConsultAuthorFamily()
	policy, e := a.poolPolicy()
	if e != nil {
		return nil, fail(exitConfig, "POLICY_UNAVAILABLE: %v", e)
	}
	p := &selPlan{policy: policy, order: slices.Clone(policy.Order), req: req, at: a.Now()}
	// One read of the announced resets serves the whole selection. An
	// unreadable document ranks as none does; the record says so.
	ctx, unread := a.withAnnouncedResets(ctx)
	defer func() {
		if unread() {
			p.degraded = append(p.degraded, announcedResetUnread)
		}
	}()
	if admPolicy, err := loadAdmissionPolicy(os.Getenv, a.Home); err == nil {
		p.admPolicy = admPolicy
	}
	if a.LiveAccountJobs != nil {
		p.runningJobs, p.runningJobsErr = a.LiveAccountJobs(ctx, a.RequestID)
	}
	if req.workAmbiguous {
		p.degraded = append(p.degraded, "work_marker_ambiguous")
	}
	if req.work != nil && req.work.invalid {
		p.degraded = append(p.degraded, "work_seats_invalid")
	}
	if req.expectedUnreadable {
		p.degraded = append(p.degraded, "expected_unreadable")
	}
	if req.role == "reviewer" && req.authorFamily == "" && req.route.sameFamilyOK() {
		// No preference rather than a drop (family_rule prefer_other).
		p.degraded = append(p.degraded, "author_family_unreadable")
	}
	// Hub-only cooling fails open when the snapshot is unavailable; record the gap.
	snapshot, coolingState := a.fleetSnapshot(ctx)
	if snapshot == nil {
		p.degraded = append(p.degraded, "pool_cooling_"+coolingState)
	}
	// The account mark is read from the hub's durable store as well as the
	// snapshot, so a snapshot outage (or [hub] state = off) cannot hide it
	// (hk 5138). A configured source that fails refuses commandcode accounts.
	p.accountCredit = snapshotAccountCredit(snapshot)
	if marks, read, failed := a.accountCreditMarks(ctx); read {
		if failed {
			p.accountMarksUnknown = true
			p.degraded = append(p.degraded, "credit_mark_unavailable")
		} else {
			p.mergeAccountCredit(marks)
		}
	}
	var rows []CatalogRow
	if detailed, ok := a.Quota.(interface {
		CatalogDetails(context.Context) (CatalogData, error)
	}); ok {
		data, err := detailed.CatalogDetails(ctx)
		e = err
		if err == nil {
			rows = catalogDataRows(data)
			for _, warning := range data.Warnings {
				if !strings.HasPrefix(warning, "catalog_row_invalid:") {
					continue
				}
				p.degraded = append(p.degraded, warning)
				if data.Info.Source == catalogSourceServer {
					a.warn("%s", warning)
				}
			}
		}
	} else {
		rows, e = a.Quota.Catalog(ctx)
	}
	if e != nil {
		return nil, fail(exitConfig, "POLICY_UNAVAILABLE: bench catalog unreadable: %v", e)
	}
	pres := a.newSelPresence(ctx, s, req)
	p.burnRate = func(pool string, window time.Duration) burnRate {
		return pres.burnRates(ctx, pool).rate(window, policy)
	}
	p.repo = pres.ready.repo
	p.capsGap = capsGap(pres.hosts, req.tags)
	p.degraded = append(p.degraded, pres.degraded...)
	// API credit is ranked from pacelever's hand-entered balance when one is
	// recorded (credit_expiry.go). Pool classes still carry the operator's
	// exclusion, and the account-bound gate remains authoritative.
	var creditViews map[string]PoolView
	var creditErr error
	if slices.ContainsFunc(rows, func(row CatalogRow) bool { return policy.isCredit(row.Pool) }) {
		creditViews, creditErr = a.Quota.Pools(ctx)
		if creditErr != nil {
			p.degraded = append(p.degraded, "credit_pool_status_unavailable")
		}
	}
	var pending []*selCand
	capGate := a.newPoolCapGate(rows)
	p.poolCaps = capGate.caps
	rungs := indexRungs(rows)
	floor := ""
	if req.route.top() {
		floor = req.usedFloor
		if floor == "" {
			floor = consultFloorFor(req.grade, req.designSession)
		}
	}
	staticPassing, fallbackRungs := 0, 0
	for _, row := range rows {
		c := &selCand{row: row, tier: -1, ignoreGrade: req.route.top() || req.work.active(), policySeat: policy.isSeat(row, req.grade), raise: policy.raiseFor(row, req)}
		cooling := snapshot != nil && snapshot.cools(row, p.at)
		reason, seatName, seat := a.staticDrop(row, req, floor, rungs, cooling)
		probeReason := reason
		if reason == "pool_cooling" {
			// Keep the recorded cooling reason, but count the row according to
			// the static result it would have once the pool cools off.
			probeReason, _, _ = a.staticDrop(row, req, floor, rungs, false)
		}
		switch {
		case probeReason == "":
			staticPassing++
		case floor != "" && probeReason == "grade_insufficient":
			// The rung passes every other rule with the floor off: a fallback candidate.
			if off, _, _ := a.staticDrop(row, req, "", rungs, false); off == "" {
				fallbackRungs++
			}
		}
		c.reason, c.seatName, c.seat = reason, seatName, seat
		c.shadowRequestFiltered = reason == "pool_cooling" && probeReason != ""
		c.sameFamily = seat != nil && req.ranksFamily() && req.authorFamily != "" && seat.Family == req.authorFamily
		if reason == "" {
			// Checked after the seat rules so a candidate those rules
			// drop keeps its own reason.
			if capKey := capGate.full(ctx, row); capKey != "" {
				c.reason, c.cap = reasonPoolAtCap, capKey
				c.capLive, c.capLimit = capGate.count(capKey), capGate.caps[capKey]
			}
		}
		if c.reason != "" {
			c.outcome = "dropped:" + c.reason
			p.cands = append(p.cands, c)
			continue
		}
		// A candidate is a profile/rung/account, never a provider-level pool.
		bindings := pres.bindings(c.seat, c.seatName, row.Pool)
		p.addExcludedBindings(row.Pool, pres.excludedOnlyBindings(c.seat, row.Pool, bindings))
		if len(bindings) == 0 {
			c.reason, c.code = "no_presence", outcomeAuthUnavailable
			if drop := pres.firstDrop(c.seat); drop != "" {
				// Every host that held the account was dropped by readiness.
				c.reason, c.code = drop, outcomeNoEligibleHost
			} else if !pres.hasHost(c.seat) {
				c.reason, c.code = "no_eligible_host", outcomeNoEligibleHost
			}
			c.outcome = "dropped:" + c.reason
			p.cands = append(p.cands, c)
			continue
		}
		for _, binding := range bindings {
			x := *c
			x.accountKey, x.hosts, x.holders = binding.key, binding.hosts, binding.holders
			p.cands = append(p.cands, &x)
			// A stop of this account holds it alone. Judged before the reading,
			// so a held account is never measured, as a held band is not.
			if snapshot != nil && snapshot.coolsAccount(binding.key, p.at) {
				x.reason, x.outcome = "pool_cooling", "dropped:pool_cooling"
				continue
			}
			if policy.isCredit(row.Pool) {
				if creditErr != nil {
					x.reason, x.code, x.outcome = "quota_unknown", outcomeQuotaUnknown, "dropped:quota_unknown"
					continue
				}
				view := creditViews[row.Pool]
				if view.CreditUnavailable {
					if !slices.Contains(p.degraded, "credit_balance_unavailable") {
						p.degraded = append(p.degraded, "credit_balance_unavailable")
					}
				}
				p.classify(&x, view)
				if x.reason == "" {
					pending = append(pending, &x)
				}
				continue
			}
			acc := pres.account(ctx, binding.key, row.Pool, binding.holders, false)
			x.measuredAt, x.stale = acc.MeasuredAt, acc.Observed && !acc.Fresh
			x.windows = acc.windows()
			if why := sharedReason(binding.key, acc); why != "" || acc.Quota == nil {
				x.code = pres.accountFailureCode(binding.key)
				x.reason = pres.accountDropReason(binding.key)
				x.outcome = "dropped:" + x.reason
				x.judgments = []quotaJudgment{pres.unknownJudgment(binding, why)}
				continue
			}
			p.classifyRung(&x, acc.Quota)
			if x.code == outcomeQuotaUnknown {
				acc = pres.account(ctx, binding.key, row.Pool, binding.holders, true)
				x.measuredAt, x.stale = acc.MeasuredAt, acc.Observed && !acc.Fresh
				x.windows = acc.windows()
				if sharedReason(binding.key, acc) == "" && acc.Quota != nil {
					x.reason, x.code, x.outcome = "", "", ""
					p.classifyRung(&x, acc.Quota)
				} else {
					x.code = pres.accountFailureCode(binding.key)
					x.reason, x.outcome = pres.accountDropReason(binding.key), "dropped:"+pres.accountDropReason(binding.key)
				}
			}
			if x.reason == "" && IsFreeRung(x.row.Profile) {
				// Concurrent free-band launches per account are capped by
				// [quota].free_band_per_account (default 1): a burst's launch
				// past the cap already moves to another pool (hk 4765).
				if key, live := capGate.freeAccountFull(ctx, binding.key); key != "" {
					x.reason, x.code = reasonPoolAtCap, outcomeQuotaExhausted
					x.cap, x.capLive, x.capLimit = key, live, capGate.freeLimit
					x.outcome = "dropped:" + x.reason
				}
			}
			if x.reason == "" {
				pending = append(pending, &x)
			}
		}
	}
	// Fallback (consult_floor.go): no rung passes at the floor, a rung below it
	// passes every other rule, and the asker's task grade is below SS. Retry once
	// at the asker's own grade, stamped. Unrated and absent rungs never fall back
	// (they fail on other rules), and quota or presence holds count as passing.
	if staticPassing == 0 && fallbackRungs > 0 && req.route.top() && req.grade != "" && req.usedFloor == "" && gradeOrder[floor] > gradeOrder[req.grade] {
		req.usedFloor, req.fallback = req.grade, "no_rung_at_floor"
		return a.selectFor(ctx, s, req)
	}
	p.degraded = append(p.degraded, capGate.degraded()...)
	orderSelCands(pending)
	for _, pool := range p.creditMissing {
		a.warn("credit_usd_missing pool=%s", pool)
	}
	p.setRanked(pending)
	pres.admitHostFirst(ctx, s, p, pending)
	p.markRoleEffort()
	if p.chosen == nil {
		if pres.refreshPending {
			return p, ErrQuotaRefreshPending
		}
		if req.work.active() {
			var next *workSelection
			if req.work.OnUnavailable == workGrade {
				retry := *req.work
				retry.Fallback = true
				next = &retry
			} else {
				var void bool
				if next, void = a.nextWork(req.work, req.route); void {
					p.degraded = append(p.degraded, "work_seats_invalid")
				}
			}
			if next != nil {
				req.work = next
				selection, err := a.selectFor(ctx, s, req)
				// The next pass may not judge this list's seats, so an
				// unread one here still marks its refusal.
				return selection, markUnreadSeats(pres.quotaUnread, err)
			}
		}
		if req.consultFallbackFamily != "" && !req.consultFamilyFallbackUsed && p.otherFamilyAdmissionFailed() {
			req.excludeFamilies = slices.DeleteFunc(slices.Clone(req.excludeFamilies), func(family string) bool {
				return family == req.consultFallbackFamily
			})
			req.consultFamilyFallbackUsed = true
			req.consultOnlyFamily = req.consultFallbackFamily
			retry, err := a.selectFor(ctx, s, req)
			if err == nil {
				retry.req.fallback = "same_family_no_other_admitted"
			}
			return retry, err
		}
		selection, err := a.selectionRefused(ctx, s, req, p)
		return selection, markUnreadSeats(pres.quotaUnread, err)
	}
	return p, nil
}

// markUnreadSeats marks a refusal reached after quota-unread seats were set
// aside (ErrQuotaUnreadSeats). A pending refresh stays as it is.
func markUnreadSeats(unread bool, err error) error {
	if !unread || err == nil || errors.Is(err, ErrQuotaRefreshPending) || errors.Is(err, ErrQuotaUnreadSeats) {
		return err
	}
	return fmt.Errorf("%w: %w", ErrQuotaUnreadSeats, err)
}

func (p *selPlan) otherFamilyAdmissionFailed() bool {
	for _, candidate := range p.cands {
		if candidate.seat == nil || candidate.seat.Family == p.req.authorFamily {
			continue
		}
		if candidate.code == outcomeQuotaExhausted || candidate.code == outcomeNoRoleCandidate || candidate.reason == reasonPoolAtCap {
			return true
		}
	}
	return false
}

// markRoleEffort records how the consult role-effort cap shaped the
// selection. A family's role effort is the role's effort unless family_effort
// names the family. Without --allow-escalation a rung above it is never
// a candidate (above_role_effort). When its family's role-effort rung was not
// placed either — dropped by seat rules, refused at its gate (an unplaced E6
// seat), or absent from the catalog — the family is skipped
// role_effort_unplaced with that cause, so the choice falls through to the
// next family at the role effort instead of climbing. With
// --allow-escalation a chosen rung above the role effort is the escalation.
func (p *selPlan) markRoleEffort() {
	rt := p.req.route
	if rt.roleEffortCap() == "" {
		return
	}
	placed := map[string]bool{}
	causes := map[string]string{}
	for _, c := range p.cands {
		if c.row.Effort != rt.roleEffortFor(c.row) {
			continue
		}
		if c.outcome == "chosen" || c.outcome == "below_choice" {
			placed[c.row.Profile] = true
		} else if _, ok := causes[c.row.Profile]; !ok {
			causes[c.row.Profile] = c.reason
		}
	}
	cause := func(profile string) string {
		if why, ok := causes[profile]; ok && why != "" {
			return why
		}
		return "no_role_effort_rung"
	}
	if c := p.chosen; c != nil {
		roleCap := rt.roleEffortFor(c.row)
		if aboveEffort(c.row.Effort, roleCap) {
			p.escalation = map[string]any{"profile": c.row.Profile, "role_effort": roleCap, "chosen_effort": c.row.Effort, "by": "allow_escalation", "role_effort_cause": cause(c.row.Profile)}
			if placed[c.row.Profile] {
				p.escalation["role_effort_cause"] = "ranked_after"
			}
		} else if key := rt.familyEffortKey(c.row); key != "" && c.row.Effort == roleCap {
			p.familyEffort = map[string]any{"profile": c.row.Profile, "key": key, "effort": roleCap, "gate": c.row.Gate}
		}
	}
	if p.req.allowEscalation {
		return
	}
	for _, c := range p.cands {
		roleCap := rt.roleEffortFor(c.row)
		// An explicit --effort pins another rung: the role-effort rung was
		// never asked, so it cannot be called unplaced.
		if c.reason != reasonAboveRoleEffort || placed[c.row.Profile] || p.req.effort != "" && p.req.effort != roleCap {
			continue
		}
		c.reason, c.outcome = reasonRoleEffortUnplaced, "dropped:"+reasonRoleEffortUnplaced
		if !slices.ContainsFunc(p.roleSkips, func(m map[string]any) bool { return m["profile"] == c.row.Profile }) {
			p.roleSkips = append(p.roleSkips, map[string]any{"profile": c.row.Profile, "reason": reasonRoleEffortUnplaced, "role_effort": roleCap, "cause": cause(c.row.Profile)})
		}
	}
}

// orderSelCands ranks tiered candidates: waste-risk subscription pools first,
// by waste urgency, then waste, free, credit and ranked, then grade fit and
// the remaining tie-breaks. Inside the credit band a pool with a dollar balance
// outranks one without and is ordered by the dollars at risk per hour until
// expiry; a percent-only entry keeps the percentage rule. A candidate whose
// pool reset can be paced always ranks ahead of one whose cannot; candidates
// without urgency keep the lower projected use at reset (the used percentage
// when it cannot be paced yet), then smaller effort and catalog score.
// Profile is the final deterministic tie-break.
func orderSelCands(pending []*selCand) {
	// Credit pacing: a pool on pace to use up its longest window ranks behind
	// credit, but only when a credit pool with a recorded balance is a
	// candidate; a credit pool with no balance (or none recorded) never takes
	// work ahead of subscription quota.
	creditLeft := slices.ContainsFunc(pending, func(c *selCand) bool { return c.creditPool && c.creditLeft })
	for _, c := range pending {
		c.behindCredit = creditLeft && c.paced
	}
	sortSelCands(pending)
}

// candGroup is a candidate's ordering group inside its band: a dollar credit
// (money at risk) first, then a candidate whose reset can be paced (urgency),
// then an unpaceable one. The group is compared before its own key so a credit
// pool and another candidate compare transitively; comparing the USD
// rule pairwise with the nil-urgency rule does not.
func candGroup(c *selCand) int {
	switch {
	case c.usdUrgency != nil:
		return 0
	case c.urgency != nil:
		return 1
	default:
		return 2
	}
}

// sortSelCands orders candidates using their existing behindCredit values.
// Live selection and the waste_first shadow share the policy seat and unused
// raise post-passes.
func sortSelCands(pending []*selCand) {
	slices.SortStableFunc(pending, selCandComparator(pending))
	promotePolicySeats(pending)
	raiseUnused(pending)
}

// seatBand matches selCandComparator's poolKey.
type seatBand struct {
	pool, name         string
	tier               int
	risk, behind, fits bool
	atCutoff           bool
}

func (c *selCand) seatBand() seatBand {
	return seatBand{c.row.Pool, c.tierName, c.tier, c.risk, c.behindCredit, c.fits(), c.atCutoff}
}

func promotePolicySeats(pending []*selCand) {
	for i, seat := range pending {
		if !seat.policySeat || seat.ignoreGrade {
			continue
		}
		band := seat.seatBand()
		first := slices.IndexFunc(pending[:i], func(c *selCand) bool { return c.seatBand() == band })
		if first < 0 || (pending[first].policySeat && !pending[first].ignoreGrade) {
			continue
		}
		copy(pending[first+1:i+1], pending[first:i])
		pending[first] = seat
	}
}

// selCandComparator sets the cross-pool order before the policy seat takes
// its pool's first place in each band. Waste-risk, free, credit and ranked
// candidates are grouped by pool. Ranked pools compare by the named seat's
// room (roomOrder) before grade, falling back to the lowest fitting row
// when the group has no named seat.
func selCandComparator(pending []*selCand) func(*selCand, *selCand) int {
	// A pool's seat supplies its cross-pool key. Grouping all its rows behind
	// that key makes the comparison transitive.
	type poolKey struct {
		pool, name         string
		tier               int
		risk, behind, fits bool
		atCutoff           bool
	}
	seats := make(map[poolKey]*selCand)
	key := func(c *selCand) poolKey {
		return poolKey{c.row.Pool, c.tierName, c.tier, c.risk, c.behindCredit, c.fits(), c.atCutoff}
	}
	rankedKey := func(k poolKey) bool { return k.name == "ranked" && !k.risk }
	grouped := func(c *selCand) bool {
		return !c.ignoreGrade && (c.risk || c.tierName == "free" || c.tierName == creditTier || c.tierName == "ranked")
	}
	// inGroup orders one pool group's rows: a ranked pool's policy seat first.
	inGroup := func(x, y *selCand) int {
		if rankedKey(key(x)) && x.policySeat != y.policySeat {
			if x.policySeat {
				return -1
			}
			return 1
		}
		return compareSelCands(x, y, true)
	}
	for _, c := range pending {
		if !grouped(c) {
			continue
		}
		k := key(c)
		if seat := seats[k]; seat == nil || inGroup(c, seat) < 0 {
			seats[k] = c
		}
	}
	return func(x, y *selCand) int {
		if grouped(x) && grouped(y) {
			kx, ky := key(x), key(y)
			if kx == ky {
				return inGroup(x, y)
			}
			// Ranked pools compare by room, then by today's grade-first order;
			// the other groups never compare grade across pools.
			room := rankedKey(kx) && rankedKey(ky)
			if c := compareCands(seats[kx], seats[ky], room, room); c != 0 {
				return c
			}
			return cmp.Compare(kx.pool, ky.pool)
		}
		return compareSelCands(x, y, true)
	}
}

func compareSelCands(x, y *selCand, compareGrade bool) int {
	return compareCands(x, y, compareGrade, false)
}

// roomOrder is a non-risk candidate's projected room, the measure the waste,
// free and credit bands use: one group key, then that group's own key: a
// dollar credit first by dollars at risk, then a candidate whose reset can be
// paced by urgency, then an unpaceable one. Comparing the group before its
// key keeps credit candidates in one strict weak ordering; mixing the USD
// pairwise rule with the nil-urgency rule produced a cycle (A before B, B
// before C, C before A).
func roomOrder(x, y *selCand) int {
	if xg, yg := candGroup(x), candGroup(y); xg != yg {
		return xg - yg
	}
	if x.usdUrgency != nil && y.usdUrgency != nil {
		if c := cmp.Compare(*y.usdUrgency, *x.usdUrgency); c != 0 {
			return c
		}
	}
	// A paceable reset ranks ahead of an unpaceable one at this position, as it
	// did before the group key. Without the presence rule a USD-credit tie with
	// one urgency set fell through to the profile key, which closed a cycle
	// with the urgency key.
	if (x.urgency != nil) != (y.urgency != nil) {
		if x.urgency != nil {
			return -1
		}
		return 1
	}
	if x.urgency != nil {
		return cmp.Compare(*y.urgency, *x.urgency)
	}
	return 0
}

// compareCands is compareSelCands with roomFirst: a non-risk pair is ordered
// by roomOrder before grade fit instead of after it.
func compareCands(x, y *selCand, compareGrade, roomFirst bool) int {
	// A pool at its admission cutoff ranks behind every pool admission would
	// accept, whatever its band or waste risk. When every candidate is at its
	// cutoff the key ties and the order is unchanged.
	if x.atCutoff != y.atCutoff {
		if y.atCutoff {
			return -1
		}
		return 1
	}
	// Waste-risk pools rank ahead of every tier, free included. Stale
	// dollar-bearing credit ranks behind subscriptions because it no longer
	// has a usable balance. Inside a tier, candidates whose shortest window
	// fits the job rank first.
	if x.risk != y.risk {
		if x.risk {
			return -1
		}
		return 1
	}
	if x.behindCredit != y.behindCredit {
		if y.behindCredit {
			return -1
		}
		return 1
	}
	if x.staleCredit != y.staleCredit {
		if x.staleCredit {
			return 1
		}
		return -1
	}
	if !x.risk {
		xb, yb := x.tier*2, y.tier*2
		if x.tierName == creditTier {
			xb++
		}
		if y.tierName == creditTier {
			yb++
		}
		if xb != yb {
			return xb - yb
		}
	}
	// Headroom: a candidate whose shortest window fits the job's expected
	// hours ranks ahead of one that does not, before waste urgency and grade.
	// It is a row-level key, so the comparison stays transitive.
	if x.fits() != y.fits() {
		if x.fits() {
			return -1
		}
		return 1
	}
	if x.risk {
		// Waste-risk pools rank among themselves by the higher urgency.
		if c := cmp.Compare(*y.urgency, *x.urgency); c != 0 {
			return c
		}
	}
	if roomFirst && !x.risk {
		if c := roomOrder(x, y); c != 0 {
			return c
		}
	}
	// Grade fit: the lowest grade that satisfies the task.
	if gx, gy := gradeOrder[x.row.Grade], gradeOrder[y.row.Grade]; compareGrade && !x.ignoreGrade && gx != gy {
		return gx - gy
	}
	if !x.risk {
		if c := roomOrder(x, y); c != 0 {
			return c
		}
	}
	if c := cmp.Compare(rankBlocking(firstPct(x.longProj, x.blocking)), rankBlocking(firstPct(y.longProj, y.blocking))); c != 0 {
		return c
	}
	// Family is a tie-break after band and room: an other-family seat ranks
	// ahead of a same-family one. A row-level key, so the order stays
	// transitive.
	if x.sameFamily != y.sameFamily {
		if y.sameFamily {
			return -1
		}
		return 1
	}
	if x.ignoreGrade {
		if c := cmp.Compare(topProfileRank(x.row), topProfileRank(y.row)); c != 0 {
			return c
		}
	}
	if ex, ey := rankEffort(x.row.Effort), rankEffort(y.row.Effort); ex != ey {
		return ex - ey
	}
	if c := cmp.Compare(rankScore(x.row.Score), rankScore(y.row.Score)); c != 0 {
		return c
	}
	if c := cmp.Compare(x.row.Profile, y.row.Profile); c != 0 {
		return c
	}
	return cmp.Compare(x.row.Effort, y.row.Effort)
}

// horizonClause renders the optional waste-risk horizon for the rule text.
func horizonClause(h float64) string {
	if h > 0 {
		return fmt.Sprintf(", resetting within %gh", h)
	}
	return ", any reset distance"
}

func firstPct(a, b *float64) *float64 {
	if a != nil {
		return a
	}
	return b
}
func rankBlocking(b *float64) float64 {
	if b == nil {
		return 1e9
	}
	return *b
}
func rankScore(s *float64) float64 {
	if s == nil {
		return -1e9
	}
	return -(*s)
}
func gatePool(gate string) string {
	if strings.HasPrefix(strings.TrimSpace(gate), "{") {
		var receipt struct {
			Pool string `json:"provider_id"`
		}
		if json.Unmarshal([]byte(gate), &receipt) == nil {
			return receipt.Pool
		}
		return ""
	}
	for _, word := range strings.Fields(strings.SplitN(gate, "\n", 2)[0]) {
		if w, ok := strings.CutPrefix(word, "pool="); ok {
			return w
		}
	}
	return ""
}

func (p *selPlan) setRanked(ranked []*selCand) {
	p.ranked = ranked
	p.policyBandSeats = nil
	for i, c := range ranked {
		if !isPolicyBandSeat(ranked, i) {
			continue
		}
		if p.policyBandSeats == nil {
			p.policyBandSeats = make(map[*selCand]bool)
		}
		p.policyBandSeats[c] = true
	}
}

func isPolicyBandSeat(ordered []*selCand, i int) bool {
	c := ordered[i]
	if !c.policySeat || c.ignoreGrade || (c.tierName == "ranked" && !c.risk) {
		return false
	}
	band := c.seatBand()
	// A raised row moved ahead of the seat takes nothing from its seat mark.
	return !slices.ContainsFunc(ordered[:i], func(other *selCand) bool { return other.raisedOver == nil && other.seatBand() == band })
}

// record renders the selection decision embedded in the job.placement event:
// the request, the policy version, every catalog rung's outcome and the
// chosen seat.
func (p *selPlan) record() map[string]any {
	cands := []any{}
	// A ranked pool's seat is its first candidate in rank order; the pool is
	// ordered by that seat's waste urgency.
	seats := map[string]*selCand{}
	for _, c := range p.ranked {
		if _, ok := seats[c.row.Pool]; !ok && c.tierName == "ranked" && !c.risk && !c.ignoreGrade {
			seats[c.row.Pool] = c
		}
	}
	for _, c := range p.cands {
		row := map[string]any{"profile": c.row.Profile, "effort": c.row.Effort, "grade": c.row.Grade, "pool": c.row.Pool, "gate": c.row.Gate, "model_id": c.row.ModelID, "outcome": c.outcome}
		host := c.host
		if host == "" {
			host = c.evidenceHost()
		}
		row["account_key"], row["host"], row["outcome_code"] = c.accountKey, host, c.code
		if !c.measuredAt.IsZero() {
			row["reading_age_s"] = p.at.Sub(c.measuredAt).Round(time.Second).Seconds()
		}
		if c.stale {
			row["stale"] = true
		}
		if len(c.windows) > 0 && slices.Contains(multiAccountPools, c.row.Pool) {
			row["windows"] = c.windows.rows()
		}
		if c.seatName != "" {
			row["seat"] = c.seatName
		}
		if c.tierName != "" {
			row["tier"] = c.tierName
		}
		if c.reason != "" {
			row["reason"] = c.reason
		}
		if !c.creditSince.IsZero() {
			row["since"] = c.creditSince.UTC().Format(time.RFC3339Nano)
		}
		if c.cap != "" {
			row["cap"] = c.cap
			row["cap_live"], row["cap_limit"] = c.capLive, c.capLimit
		}
		if c.projected != nil {
			row["projected_pct"] = *c.projected
		}
		if c.blocking != nil {
			row["used_pct"] = *c.blocking
		}
		row["waste_risk"] = c.risk
		if c.atCutoff {
			row["at_admission_cutoff"] = true
			row["admission_cutoff_pct"] = c.cutoff
		}
		if c.wasteGroup != "" {
			row["waste_group"] = c.wasteGroup
		}
		if c.longProj != nil {
			row["long_projected_pct"] = *c.longProj
		}
		if c.paced {
			row["paced"] = true
			row["behind_credit"] = c.behindCredit
		}
		if c.unused != nil {
			row["unused_at_reset_pct"] = *c.unused
		}
		if c.credit != nil {
			row["credit"] = c.credit.record()
		}
		if c.tier >= 0 {
			// Ranked candidates state how they were ordered: by dollars at
			// risk per hour for a dollar credit, else by waste urgency when the
			// pool's longest window's reset was paceable, else by the
			// projected-at-reset fallback.
			switch {
			case c.usdUrgency != nil:
				row["usd_urgency"] = *c.usdUrgency
				row["waste_order"] = "usd"
			case c.urgency != nil:
				row["waste_urgency"] = *c.urgency
				row["waste_order"] = "reset"
			default:
				row["waste_order"] = "projected_fallback"
			}
			if c.resetHrs != nil {
				row["reset_hours"] = *c.resetHrs
			}
		}
		if seat := seats[c.row.Pool]; seat != nil && c.tierName == "ranked" && !c.risk && !c.ignoreGrade {
			if seat.urgency != nil {
				row["pool_waste_urgency"] = *seat.urgency
			}
			if seat == c {
				row["seat_source"] = "lowest_fit"
				if c.policySeat {
					row["seat_source"] = "policy"
				}
			}
		} else if p.policyBandSeats[c] {
			row["seat_source"] = "policy"
		}
		if h := c.headroom; h != nil {
			headroom := map[string]any{"fits": h.fits, "remaining_pct": h.remainingPct, "burn_pct_per_h": h.burnPctPerH, "burn_source": h.burnSource, "expected_hours": h.expectedHours, "reset_hours": h.resetHours}
			if h.burnReason != "" {
				headroom["burn_reason"] = h.burnReason
			}
			if h.burnWindow != "" {
				headroom["burn_window"] = h.burnWindow
			}
			row["headroom"] = headroom
		}
		if c.announced != nil {
			row["announced_reset"] = c.announced.record()
		}
		if len(c.judgments) > 0 {
			row["quota_gates"] = c.judgments
		}
		cands = append(cands, row)
	}
	tags := p.req.tags
	if tags == nil {
		tags = []string{}
	}
	rec := map[string]any{
		"routing_role":   routingRole(p.req),
		"outcome_code":   p.outcome,
		"mode":           "auto",
		"decision":       fmt.Sprintf("urgency=%s source=%s tiers=%s", p.req.urgency, p.req.urgencySource, strings.Join(p.order, ">")),
		"rule":           fmt.Sprintf("hosts first; within each host, waste-risk subscription pools rank by waste urgency (unused share per hour until reset), then band (waste, free, credit, then ranked); within risk, free and credit bands pools compete by their lowest fitting seat, with higher rows after that seat; ranked pools compete by their seat (the pool policy's named row for the grade, else the lowest grade >= %s that fits), the pool with the most room (waste urgency) first and ties by lowest grade; credit expiry (dollars at risk per hour, else remaining percent per hour), waste urgency and smaller effort; waste < %g%%, excluded >= %g%% projected; a pool whose reading of any window is at or above its admission cutoff (at_admission_cutoff; the cutoff is the admission policy's, shown per row as admission_cutoff_pct) ranks behind every pool admission would accept, before any band", p.req.grade, *p.policy.WasteBelow, *p.policy.ExcludeAt),
		"waste_risk":     map[string]any{"horizon_hours": *p.policy.WasteRisk.HorizonHours, "min_unused_pct": *p.policy.WasteRisk.MinUnusedPct},
		"policy_version": p.policy.Version,
		"policy_source":  p.policy.SourceDoc,
		"pool_policy":    map[string]any{"source": p.policy.Source, "differs_from_builtin": append([]string{}, p.policy.DiffersFromBuiltin...)},
		"requested":      map[string]any{"grade": p.req.grade, "t": p.req.t, "role": p.req.role, "tags": tags, "effort": p.req.effort, "allow_escalation": p.req.allowEscalation},
		"urgency":        p.req.urgency,
		"urgency_source": p.req.urgencySource,
		"tiers":          p.order,
		"candidates":     cands,
		"at":             p.at.Format(time.RFC3339Nano),
	}
	if p.req.route.top() {
		rec["consult"] = p.consultStamp()
	}
	if c := p.chosen; c != nil {
		canon := c.row.Profile
		if c.seat != nil {
			canon = c.seat.Canon
		}
		chosen := map[string]any{"seat": c.seatName, "canon": canon, "effort": c.row.Effort, "model_id": c.row.ModelID, "pool": c.row.Pool, "gate": c.row.Gate, "tier": c.tierName, "grade": c.row.Grade, "waste_risk": c.risk}
		if c.wasteGroup != "" {
			chosen["waste_group"] = c.wasteGroup
		}
		chosen["account_key"], chosen["host"], chosen["outcome_code"] = c.accountKey, c.host, c.code
		rec["account_key"], rec["host"] = c.accountKey, c.host
		why := fmt.Sprintf("tier=%s grade=%s for task %s", c.tierName, c.row.Grade, p.req.grade)
		if c.risk {
			why = "waste_risk " + why
		}
		if c.credit != nil {
			why += " " + c.credit.note()
			chosen["credit"] = c.credit.record()
		}
		if c.projected != nil {
			chosen["projected_pct"] = *c.projected
			why += fmt.Sprintf(" projected=%.0f%%", *c.projected)
		}
		if c.urgency != nil {
			chosen["waste_urgency"] = *c.urgency
			why += fmt.Sprintf(" waste_urgency=%.2f", *c.urgency)
		}
		if c.usdUrgency != nil {
			chosen["usd_urgency"] = *c.usdUrgency
		}
		if c.announced != nil {
			chosen["announced_reset"] = c.announced.record()
			why += c.announced.note()
		}
		chosen["why"] = why
		if c.raisedOver != nil {
			chosen["raised_from"] = c.raisedOver.record()
		}
		rec["chosen"] = chosen
	}
	if p.req.work != nil {
		rec["work"] = p.req.work.record()
	}
	if len(p.degraded) > 0 {
		rec["degraded"] = p.degraded
	}
	if p.hosts != nil {
		hosts := []any{}
		order := []string{}
		for _, t := range p.hosts {
			hosts = append(hosts, t.record())
			if t.rank > 0 && !slices.Contains(order, t.host.name) {
				order = append(order, t.host.name)
			}
		}
		rec["hosts"] = hosts
		rec["host_order"] = order
		rec["host_rule"] = "hosts that fit (caps, roles, grades, hub availability) ranked by load bucket, then hub score (including recent placement cost) before the hub decision, or load when no complete score set; on each host its present accounts in pool order (waste, then free, credit, then ranked); first admitted pair wins; subscription pools paced behind credit and pools over their reset line are a last band tried on the hosts again (pass 2) only when no other account was admitted on any host (pass 1)"
	}
	if p.req.route != nil {
		rt := p.req.route.record(p.routeRefusal)
		if p.before != nil {
			// The role's own attempt, every profile exhausted, before the
			// downgrade_to retry this record chose from.
			rt["before_downgrade"] = p.before.record()["candidates"]
		}
		if len(p.roleSkips) > 0 {
			rt["skipped"] = p.roleSkips
		}
		if p.escalation != nil {
			rt["escalation"] = p.escalation
		}
		if p.familyEffort != nil {
			rt["family_effort_chosen"] = p.familyEffort
		}
		rec["routing"] = rt
	}
	return rec
}
