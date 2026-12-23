package panewire

import (
	"errors"
	"fmt"
	"os"
	"slices"
	"strings"
	"testing"

	"gopkg.in/yaml.v3"
)

// releaseGateJobs are the release.yml jobs whose `if:` decides whether the
// fallback tests, the build and the publish step run for a tag release.
var releaseGateJobs = []string{"test", "test-shard", "build", "publish"}

// releaseJobContext is the slice of a workflow run the release job `if:`
// conditions can observe: the event fields, the publish input, the cancelled
// flag, and the needs.* results and outputs the earlier jobs left behind.
type releaseJobContext struct {
	eventName string
	refType   string
	refName   string
	publish   bool
	cancelled bool
	results   map[string]string
	outputs   map[string]map[string]string
}

func (c *releaseJobContext) lookup(path string) (any, error) {
	parts := strings.Split(path, ".")
	switch parts[0] {
	case "github":
		if len(parts) == 2 {
			switch parts[1] {
			case "event_name":
				return c.eventName, nil
			case "ref_type":
				return c.refType, nil
			case "ref_name":
				return c.refName, nil
			}
		}
	case "inputs":
		if len(parts) == 2 && parts[1] == "publish" {
			return c.publish, nil
		}
	case "needs":
		if len(parts) >= 3 {
			job := parts[1]
			if len(parts) == 3 && parts[2] == "result" {
				return c.results[job], nil
			}
			if len(parts) >= 4 && parts[2] == "outputs" {
				return c.outputs[job][strings.Join(parts[3:], ".")], nil
			}
		}
	}
	return nil, fmt.Errorf("unsupported context path %q", path)
}

// ghExpr is one node of the GitHub Actions expression subset the release
// `if:` lines use: ||, &&, !, ==, !=, parentheses, single-quoted strings,
// dotted context paths and the always/cancelled/startsWith functions. Any
// other operator is a parse error, so a new one fails the pin loudly instead
// of being skipped.
type ghExpr interface {
	evalGH(ctx *releaseJobContext) (any, error)
}

type ghString string

func (s ghString) evalGH(*releaseJobContext) (any, error) { return string(s), nil }

type ghPath string

func (p ghPath) evalGH(ctx *releaseJobContext) (any, error) { return ctx.lookup(string(p)) }

type ghNot struct{ expr ghExpr }

func (n ghNot) evalGH(ctx *releaseJobContext) (any, error) {
	v, err := n.expr.evalGH(ctx)
	if err != nil {
		return nil, err
	}
	return !ghTruthy(v), nil
}

type ghAnd struct{ left, right ghExpr }

func (a ghAnd) evalGH(ctx *releaseJobContext) (any, error) {
	l, err := a.left.evalGH(ctx)
	if err != nil {
		return nil, err
	}
	if !ghTruthy(l) {
		return false, nil
	}
	r, err := a.right.evalGH(ctx)
	if err != nil {
		return nil, err
	}
	return ghTruthy(r), nil
}

type ghOr struct{ left, right ghExpr }

func (o ghOr) evalGH(ctx *releaseJobContext) (any, error) {
	l, err := o.left.evalGH(ctx)
	if err != nil {
		return nil, err
	}
	if ghTruthy(l) {
		return true, nil
	}
	r, err := o.right.evalGH(ctx)
	if err != nil {
		return nil, err
	}
	return ghTruthy(r), nil
}

type ghCompare struct {
	left, right ghExpr
	ne          bool
}

func (c ghCompare) evalGH(ctx *releaseJobContext) (any, error) {
	l, err := c.left.evalGH(ctx)
	if err != nil {
		return nil, err
	}
	r, err := c.right.evalGH(ctx)
	if err != nil {
		return nil, err
	}
	eq := ghLooseEqual(l, r)
	if c.ne {
		eq = !eq
	}
	return eq, nil
}

type ghCall struct {
	name string
	args []ghExpr
}

func (c ghCall) evalGH(ctx *releaseJobContext) (any, error) {
	switch c.name {
	case "always":
		if len(c.args) != 0 {
			return nil, errors.New("always() takes no arguments")
		}
		return true, nil
	case "cancelled":
		if len(c.args) != 0 {
			return nil, errors.New("cancelled() takes no arguments")
		}
		return ctx.cancelled, nil
	case "startsWith":
		if len(c.args) != 2 {
			return nil, errors.New("startsWith() takes two arguments")
		}
		text, err := c.args[0].evalGH(ctx)
		if err != nil {
			return nil, err
		}
		prefix, err := c.args[1].evalGH(ctx)
		if err != nil {
			return nil, err
		}
		return strings.HasPrefix(ghStringValue(text), ghStringValue(prefix)), nil
	}
	return nil, fmt.Errorf("unsupported function %s()", c.name)
}

func ghTruthy(v any) bool {
	switch x := v.(type) {
	case bool:
		return x
	case string:
		return x != ""
	case nil:
		return false
	default:
		return true
	}
}

func ghStringValue(v any) string {
	switch x := v.(type) {
	case nil:
		return ""
	case string:
		return x
	case bool:
		if x {
			return "true"
		}
		return "false"
	default:
		return fmt.Sprint(x)
	}
}

func ghLooseEqual(a, b any) bool {
	switch av := a.(type) {
	case bool:
		if bv, ok := b.(bool); ok {
			return av == bv
		}
	case string:
		if bv, ok := b.(string); ok {
			return av == bv
		}
	}
	return ghStringValue(a) == ghStringValue(b)
}

type ghTokenKind int

const (
	ghTokenEOF ghTokenKind = iota
	ghTokenLParen
	ghTokenRParen
	ghTokenComma
	ghTokenAnd
	ghTokenOr
	ghTokenNot
	ghTokenEqual
	ghTokenNotEqual
	ghTokenString
	ghTokenPath
)

type ghToken struct {
	kind ghTokenKind
	text string
}

func isGHIdentStart(c byte) bool {
	return c == '_' || 'a' <= c && c <= 'z' || 'A' <= c && c <= 'Z'
}

func isGHIdentPart(c byte) bool {
	return isGHIdentStart(c) || '0' <= c && c <= '9' || c == '-' || c == '.'
}

func lexGHExpr(src string) ([]ghToken, error) {
	var tokens []ghToken
	for i := 0; i < len(src); {
		c := src[i]
		switch {
		case c == ' ' || c == '\t' || c == '\r' || c == '\n':
			i++
		case c == '\'':
			end := strings.IndexByte(src[i+1:], '\'')
			if end < 0 {
				return nil, fmt.Errorf("unterminated string at offset %d", i)
			}
			tokens = append(tokens, ghToken{ghTokenString, src[i+1 : i+1+end]})
			i += end + 2
		case c == '(':
			tokens = append(tokens, ghToken{ghTokenLParen, "("})
			i++
		case c == ')':
			tokens = append(tokens, ghToken{ghTokenRParen, ")"})
			i++
		case c == ',':
			tokens = append(tokens, ghToken{ghTokenComma, ","})
			i++
		case strings.HasPrefix(src[i:], "&&"):
			tokens = append(tokens, ghToken{ghTokenAnd, "&&"})
			i += 2
		case strings.HasPrefix(src[i:], "||"):
			tokens = append(tokens, ghToken{ghTokenOr, "||"})
			i += 2
		case strings.HasPrefix(src[i:], "=="):
			tokens = append(tokens, ghToken{ghTokenEqual, "=="})
			i += 2
		case strings.HasPrefix(src[i:], "!="):
			tokens = append(tokens, ghToken{ghTokenNotEqual, "!="})
			i += 2
		case c == '!':
			tokens = append(tokens, ghToken{ghTokenNot, "!"})
			i++
		case c == '=':
			return nil, fmt.Errorf("bare = at offset %d; comparisons are ==", i)
		case isGHIdentStart(c):
			j := i + 1
			for j < len(src) && isGHIdentPart(src[j]) {
				j++
			}
			tokens = append(tokens, ghToken{ghTokenPath, src[i:j]})
			i = j
		default:
			return nil, fmt.Errorf("unexpected character %q at offset %d", c, i)
		}
	}
	tokens = append(tokens, ghToken{ghTokenEOF, ""})
	return tokens, nil
}

type ghParser struct {
	tokens []ghToken
	pos    int
}

func (p *ghParser) peek() ghToken { return p.tokens[p.pos] }

func (p *ghParser) take() ghToken {
	tok := p.tokens[p.pos]
	if tok.kind != ghTokenEOF {
		p.pos++
	}
	return tok
}

func parseGHExpr(src string) (ghExpr, error) {
	src = strings.TrimSpace(src)
	if strings.HasPrefix(src, "${{") {
		if !strings.HasSuffix(src, "}}") {
			return nil, fmt.Errorf("expression opens ${{ but does not close with }}: %q", src)
		}
		src = strings.TrimSpace(src[len("${{") : len(src)-len("}}")])
	}
	tokens, err := lexGHExpr(src)
	if err != nil {
		return nil, err
	}
	p := &ghParser{tokens: tokens}
	expr, err := p.parseOr()
	if err != nil {
		return nil, err
	}
	if p.peek().kind != ghTokenEOF {
		return nil, fmt.Errorf("trailing tokens in expression: %q", src)
	}
	return expr, nil
}

func (p *ghParser) parseOr() (ghExpr, error) {
	left, err := p.parseAnd()
	if err != nil {
		return nil, err
	}
	for p.peek().kind == ghTokenOr {
		p.take()
		right, err := p.parseAnd()
		if err != nil {
			return nil, err
		}
		left = ghOr{left, right}
	}
	return left, nil
}

func (p *ghParser) parseAnd() (ghExpr, error) {
	left, err := p.parseUnary()
	if err != nil {
		return nil, err
	}
	for p.peek().kind == ghTokenAnd {
		p.take()
		right, err := p.parseUnary()
		if err != nil {
			return nil, err
		}
		left = ghAnd{left, right}
	}
	return left, nil
}

func (p *ghParser) parseUnary() (ghExpr, error) {
	if p.peek().kind == ghTokenNot {
		p.take()
		inner, err := p.parseUnary()
		if err != nil {
			return nil, err
		}
		return ghNot{inner}, nil
	}
	return p.parseCompare()
}

func (p *ghParser) parseCompare() (ghExpr, error) {
	left, err := p.parsePrimary()
	if err != nil {
		return nil, err
	}
	switch p.peek().kind {
	case ghTokenEqual, ghTokenNotEqual:
		op := p.take()
		right, err := p.parsePrimary()
		if err != nil {
			return nil, err
		}
		return ghCompare{left, right, op.kind == ghTokenNotEqual}, nil
	}
	return left, nil
}

func (p *ghParser) parsePrimary() (ghExpr, error) {
	tok := p.take()
	switch tok.kind {
	case ghTokenLParen:
		expr, err := p.parseOr()
		if err != nil {
			return nil, err
		}
		if p.take().kind != ghTokenRParen {
			return nil, errors.New("missing ) in expression")
		}
		return expr, nil
	case ghTokenString:
		return ghString(tok.text), nil
	case ghTokenPath:
		if p.peek().kind != ghTokenLParen {
			return ghPath(tok.text), nil
		}
		p.take()
		var args []ghExpr
		if p.peek().kind != ghTokenRParen {
			for {
				arg, err := p.parseOr()
				if err != nil {
					return nil, err
				}
				args = append(args, arg)
				if p.peek().kind != ghTokenComma {
					break
				}
				p.take()
			}
		}
		if p.take().kind != ghTokenRParen {
			return nil, fmt.Errorf("missing ) after %s(", tok.text)
		}
		return ghCall{tok.text, args}, nil
	default:
		return nil, fmt.Errorf("unexpected token %q", tok.text)
	}
}

// releaseJobRuns evaluates the `if:` of the release jobs that decide whether
// tests, the build and publish run, for one point in a workflow run.
func releaseJobRuns(raw []byte, ctx *releaseJobContext) (map[string]bool, error) {
	var w struct {
		Jobs map[string]ciPRJob `yaml:"jobs"`
	}
	if err := yaml.Unmarshal(raw, &w); err != nil {
		return nil, err
	}
	runs := make(map[string]bool, len(releaseGateJobs))
	for _, name := range releaseGateJobs {
		job, ok := w.Jobs[name]
		if !ok {
			return nil, fmt.Errorf("release.yml has no %s job", name)
		}
		cond, err := parseGHExpr(job.If)
		if err != nil {
			return nil, fmt.Errorf("release job %s if: %w", name, err)
		}
		v, err := cond.evalGH(ctx)
		if err != nil {
			return nil, fmt.Errorf("release job %s if: %w", name, err)
		}
		runs[name] = ghTruthy(v)
	}
	return runs, nil
}

// releaseGateScenario is one gate outcome on a publishable tag: the needs
// results and gate output the run reaches, and the jobs that must run.
type releaseGateScenario struct {
	name    string
	gate    string
	reuse   string
	build   string
	test    string
	shard   string
	wantRun []string
}

func (s releaseGateScenario) context(eventName string, publish bool) *releaseJobContext {
	return &releaseJobContext{
		eventName: eventName,
		refType:   "tag",
		refName:   "v1.2.3",
		publish:   publish,
		results: map[string]string{
			"gate":       s.gate,
			"build":      s.build,
			"test":       s.test,
			"test-shard": s.shard,
		},
		outputs: map[string]map[string]string{
			"gate": {"reuse_ci_tests": s.reuse},
		},
	}
}

// checkReleaseGateJobConditions pins which release jobs a run reaches. A
// failed gate must run nothing: before hk 10163 the test jobs only checked
// the reuse output, which a failed gate never sets, so they ran anyway. A
// passed gate keeps the fallback: reuse_ci_tests skips both test jobs, and
// publish still needs the build plus either the reuse evidence or both test
// jobs. A pull request runs build alone.
func checkReleaseGateJobConditions(raw []byte) error {
	publishEvents := []struct {
		name      string
		eventName string
		publish   bool
	}{
		{"tag push", "push", false},
		{"publish dispatch", "workflow_dispatch", true},
	}
	scenarios := []releaseGateScenario{
		{
			name:  "gate failed",
			gate:  "failure",
			reuse: "",
			build: "skipped", test: "skipped", shard: "skipped",
		},
		{
			name:    "gate passed, main CI verified",
			gate:    "success",
			reuse:   "true",
			build:   "success",
			test:    "skipped",
			shard:   "skipped",
			wantRun: []string{"build", "publish"},
		},
		{
			name:    "gate passed, fallback tests pass",
			gate:    "success",
			reuse:   "false",
			build:   "success",
			test:    "success",
			shard:   "success",
			wantRun: []string{"test", "test-shard", "build", "publish"},
		},
		{
			name:    "gate passed, a test fails",
			gate:    "success",
			reuse:   "false",
			build:   "success",
			test:    "failure",
			shard:   "success",
			wantRun: []string{"test", "test-shard", "build"},
		},
	}
	var problems []string
	for _, ev := range publishEvents {
		for _, s := range scenarios {
			got, err := releaseJobRuns(raw, s.context(ev.eventName, ev.publish))
			if err != nil {
				problems = append(problems, fmt.Sprintf("%s/%s: %v", ev.name, s.name, err))
				continue
			}
			for _, job := range releaseGateJobs {
				want := slices.Contains(s.wantRun, job)
				if got[job] != want {
					problems = append(problems, fmt.Sprintf("%s/%s: %s runs=%t, want %t", ev.name, s.name, job, got[job], want))
				}
			}
		}
	}
	prRuns, err := releaseJobRuns(raw, &releaseJobContext{
		eventName: "pull_request",
		refType:   "branch",
		refName:   "feature-branch",
		results: map[string]string{
			"gate": "skipped", "build": "success", "test": "skipped", "test-shard": "skipped",
		},
		outputs: map[string]map[string]string{},
	})
	if err != nil {
		problems = append(problems, fmt.Sprintf("pull_request: %v", err))
	} else {
		for _, job := range releaseGateJobs {
			want := job == "build"
			if prRuns[job] != want {
				problems = append(problems, fmt.Sprintf("pull_request: %s runs=%t, want %t", job, prRuns[job], want))
			}
		}
	}
	if len(problems) > 0 {
		return errors.New("release job conditions:\n" + strings.Join(problems, "\n"))
	}
	return nil
}

// TestReleaseGateJobConditions pins the release.yml `if:` lines: the test
// jobs run only after a passed gate without verified main-CI reuse, build
// follows the gate's success-or-skip, publish needs the build plus the reuse
// evidence or both test jobs, and a pull request runs build alone.
func TestReleaseGateJobConditions(t *testing.T) {
	raw, err := os.ReadFile(".github/workflows/release.yml")
	if err != nil {
		t.Fatal(err)
	}
	if err := checkReleaseGateJobConditions(raw); err != nil {
		t.Fatal(err)
	}
}

// replaceOccurrence rewrites the n-th (1-based) occurrence of old in s.
func replaceOccurrence(s, old, new string, n int) (string, bool) {
	start := 0
	for i := 0; i < n; i++ {
		j := strings.Index(s[start:], old)
		if j < 0 {
			return s, false
		}
		if i == n-1 {
			at := start + j
			return s[:at] + new + s[at+len(old):], true
		}
		start += j + 1
	}
	return s, false
}

// TestReleaseGateJobConditionMutantsFail proves the pin is load-bearing:
// dropping the passed-gate clause from either test job, or turning the reuse
// comparison around, is rejected.
func TestReleaseGateJobConditionMutantsFail(t *testing.T) {
	raw, err := os.ReadFile(".github/workflows/release.yml")
	if err != nil {
		t.Fatal(err)
	}
	text := string(raw)
	if err := checkReleaseGateJobConditions(raw); err != nil {
		t.Fatalf("unmutated release.yml is invalid: %v", err)
	}
	gateClause := "needs.gate.result == 'success' && "
	if strings.Count(text, gateClause) != 2 {
		t.Fatalf("expected the passed-gate clause in exactly the two test job conditions, found %d", strings.Count(text, gateClause))
	}
	for _, tc := range []struct {
		name       string
		old        string
		repl       string
		occurrence int // 0 replaces every occurrence
	}{
		{
			name:       "test job drops the passed-gate clause",
			old:        gateClause,
			repl:       "",
			occurrence: 1,
		},
		{
			name:       "test-shard job drops the passed-gate clause",
			old:        gateClause,
			repl:       "",
			occurrence: 2,
		},
		{
			name: "reuse comparison turned around",
			old:  "needs.gate.outputs.reuse_ci_tests != 'true'",
			repl: "needs.gate.outputs.reuse_ci_tests == 'true'",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mutant := text
			if tc.occurrence == 0 {
				mutant = strings.ReplaceAll(mutant, tc.old, tc.repl)
			} else {
				var ok bool
				mutant, ok = replaceOccurrence(mutant, tc.old, tc.repl, tc.occurrence)
				if !ok {
					t.Fatalf("mutant did not apply: occurrence %d of %q not found", tc.occurrence, tc.old)
				}
			}
			if mutant == text {
				t.Fatal("mutant did not change release.yml")
			}
			if err := checkReleaseGateJobConditions([]byte(mutant)); err == nil {
				t.Fatal("mutant accepted")
			}
		})
	}
}
