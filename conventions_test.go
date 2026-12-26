package panewire

import (
	"bytes"
	"fmt"
	"go/ast"
	"go/parser"
	"go/printer"
	"go/token"
	"io/fs"
	"path/filepath"
	"sort"
	"strings"
	"testing"
)

// These tests enforce the AGENTS.md rules a syntax tree can decide, for every
// package of the module. Each rule is a function over parsed files, so
// TestConventionRulesFlagViolations can show that it still catches one.

// conventionFile is one parsed source file and its slash-separated path.
type conventionFile struct {
	path string
	fset *token.FileSet
	ast  *ast.File
}

func (f conventionFile) at(node ast.Node) string {
	return fmt.Sprintf("%s:%d", f.path, f.fset.Position(node.Pos()).Line)
}

// directWriteAllowed names the functions that may call os.WriteFile, each with
// the reason a torn file there does no harm.
var directWriteAllowed = map[string]string{
	"internal/fleet/mock.go:mock":                     "a mock pane's launch config, written before its only reader starts",
	"internal/quota/devin/probe.go:privateRepository": "a probe's throwaway directory",
	"node_artifact_legacy.go:artifactLegacyClean":     "a scratch git directory removed on return",
	"node_artifact_store.go:rawLegacyOrigin":          "a scratch git config removed on return",
}

// duplicateBodyMinLines is the shortest function, signature and closing brace
// included, that the duplicate rule compares.
const duplicateBodyMinLines = 6

func TestPersistedFilesUseTheDurableHelpers(t *testing.T) {
	files := parseModuleFiles(t, false)
	used := map[string]bool{}
	for _, violation := range directWrites(files, used) {
		t.Errorf("%s; use durable.ReplaceFileAtomically, or add a throwaway file to directWriteAllowed with its reason", violation)
	}
	for key := range directWriteAllowed {
		if !used[key] {
			t.Errorf("directWriteAllowed entry %q matches no os.WriteFile call; remove it", key)
		}
	}
}

func TestRuneCutsUseTextbound(t *testing.T) {
	for _, violation := range runeCuts(parseModuleFiles(t, false)) {
		t.Errorf("%s; use textbound.RunePrefix", violation)
	}
}

func TestFunctionsHaveOneCopy(t *testing.T) {
	for _, violation := range duplicateFunctions(parseModuleFiles(t, false)) {
		t.Errorf("%s; keep one copy in a package both can import", violation)
	}
}

func TestCleanupsDoNotWaitOnTheTestContext(t *testing.T) {
	for _, violation := range cleanupTestContexts(parseModuleFiles(t, true)) {
		t.Errorf("%s; bound the wait with context.WithoutCancel(t.Context())", violation)
	}
}

func TestConventionRulesFlagViolations(t *testing.T) {
	const body = "{\n\tfor _, v := range in {\n\t\tif v == \"\" {\n\t\t\treturn 1\n\t\t}\n\t}\n\treturn 0\n}\n"
	source := func(path, text string) conventionFile {
		fset := token.NewFileSet()
		file, err := parser.ParseFile(fset, path, "package p\n"+text, 0)
		if err != nil {
			t.Fatal(err)
		}
		return conventionFile{path: path, fset: fset, ast: file}
	}
	for _, tc := range []struct {
		name  string
		files []conventionFile
		rule  func([]conventionFile) []string
		want  int
	}{
		{"direct write", []conventionFile{source("a.go", "func f() { os.WriteFile(p, b, 0600) }")},
			func(files []conventionFile) []string { return directWrites(files, map[string]bool{}) }, 1},
		{"converted rune cut", []conventionFile{source("a.go", "func f() { _ = []rune(s)[:9] }")}, runeCuts, 1},
		{"named rune cut", []conventionFile{source("a.go", "func f() { r := []rune(s); _ = r[:9] }")}, runeCuts, 1},
		{"rune tail is not a cut to a prefix", []conventionFile{source("a.go", "func f() { r := []rune(s); _ = r[9:] }")}, runeCuts, 0},
		{"another function's rune name", []conventionFile{source("a.go", "func f() { r := []rune(s); _ = r }\nfunc g(r []byte) { _ = r[:9] }")}, runeCuts, 0},
		{"same body, two packages", []conventionFile{source("a.go", "func f(in []string) int "+body), source("x/b.go", "func g(in []string) int "+body)}, duplicateFunctions, 1},
		{"same body, two platforms", []conventionFile{source("a_linux.go", "func f(in []string) int "+body), source("a_darwin.go", "func f(in []string) int "+body)}, duplicateFunctions, 0},
		{"same body, other types", []conventionFile{source("a.go", "func f(in []string) int "+body), source("b.go", "func g(in []label) int "+body)}, duplicateFunctions, 0},
		{"cleanup on the test context", []conventionFile{source("a_test.go", "func f() { t.Cleanup(func() { ctx, _ := context.WithTimeout(t.Context(), d); _ = ctx }) }")}, cleanupTestContexts, 1},
		{"cleanup without cancel", []conventionFile{source("a_test.go", "func f() { t.Cleanup(func() { ctx, _ := context.WithTimeout(context.WithoutCancel(t.Context()), d); _ = ctx }) }")}, cleanupTestContexts, 0},
		{"test context after a cleanup", []conventionFile{source("a_test.go", "func f() { t.Cleanup(func() {}); ctx, _ := context.WithTimeout(t.Context(), d); _ = ctx }")}, cleanupTestContexts, 0},
	} {
		if got := tc.rule(tc.files); len(got) != tc.want {
			t.Errorf("%s: violations=%q, want %d", tc.name, got, tc.want)
		}
	}
}

// parseModuleFiles parses the module's test files, or its other files.
func parseModuleFiles(t *testing.T, tests bool) []conventionFile {
	t.Helper()
	var files []conventionFile
	err := filepath.WalkDir(".", func(path string, entry fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if entry.IsDir() {
			if name := entry.Name(); path != "." && (strings.HasPrefix(name, ".") || name == "testdata") {
				return filepath.SkipDir
			}
			return nil
		}
		if !strings.HasSuffix(path, ".go") || strings.HasSuffix(path, "_test.go") != tests {
			return nil
		}
		fset := token.NewFileSet()
		file, err := parser.ParseFile(fset, path, nil, parser.SkipObjectResolution)
		if err != nil {
			return err
		}
		files = append(files, conventionFile{path: filepath.ToSlash(path), fset: fset, ast: file})
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(files) == 0 {
		t.Fatal("no source files found")
	}
	return files
}

// functions calls visit for every function declaration with a body.
func (f conventionFile) functions(visit func(*ast.FuncDecl)) {
	for _, declaration := range f.ast.Decls {
		if function, ok := declaration.(*ast.FuncDecl); ok && function.Body != nil {
			visit(function)
		}
	}
}

// isCall reports whether call is receiver.name(...).
func isCall(call *ast.CallExpr, receiver, name string) bool {
	selector, ok := call.Fun.(*ast.SelectorExpr)
	if !ok || selector.Sel.Name != name {
		return false
	}
	owner, ok := selector.X.(*ast.Ident)
	return ok && owner.Name == receiver
}

// directWrites finds os.WriteFile calls outside directWriteAllowed and marks
// the allowed entries it met in used.
func directWrites(files []conventionFile, used map[string]bool) []string {
	var violations []string
	for _, file := range files {
		file.functions(func(function *ast.FuncDecl) {
			ast.Inspect(function.Body, func(node ast.Node) bool {
				call, ok := node.(*ast.CallExpr)
				if !ok || !isCall(call, "os", "WriteFile") {
					return true
				}
				key := file.path + ":" + function.Name.Name
				if _, allowed := directWriteAllowed[key]; allowed {
					used[key] = true
				} else {
					violations = append(violations, fmt.Sprintf("%s: %s calls os.WriteFile", file.at(call), key))
				}
				return true
			})
		})
	}
	return violations
}

// runeCuts finds []rune(s)[:n], written in one expression or through a
// variable of the same function. A cut of a string itself, s[:n], needs type
// information and stays a review rule.
func runeCuts(files []conventionFile) []string {
	isRunes := func(expression ast.Expr) bool {
		call, ok := expression.(*ast.CallExpr)
		if !ok {
			return false
		}
		slice, ok := call.Fun.(*ast.ArrayType)
		if !ok || slice.Len != nil {
			return false
		}
		element, ok := slice.Elt.(*ast.Ident)
		return ok && element.Name == "rune"
	}
	var violations []string
	for _, file := range files {
		if file.path == "internal/textbound/textbound.go" {
			continue
		}
		file.functions(func(function *ast.FuncDecl) {
			runes := map[string]bool{}
			ast.Inspect(function.Body, func(node ast.Node) bool {
				if assign, ok := node.(*ast.AssignStmt); ok && len(assign.Lhs) == len(assign.Rhs) {
					for i, value := range assign.Rhs {
						if name, ok := assign.Lhs[i].(*ast.Ident); ok && isRunes(value) {
							runes[name.Name] = true
						}
					}
				}
				return true
			})
			ast.Inspect(function.Body, func(node ast.Node) bool {
				cut, ok := node.(*ast.SliceExpr)
				if !ok || cut.Low != nil || cut.High == nil {
					return true
				}
				name, named := cut.X.(*ast.Ident)
				if isRunes(cut.X) || named && runes[name.Name] {
					violations = append(violations, file.at(cut)+": cuts a []rune by hand")
				}
				return true
			})
		})
	}
	return violations
}

// duplicateFunctions finds functions that share a signature and a body, names
// and comments aside. Methods are left out, since each type needs its own, and
// so are files built for one platform.
func duplicateFunctions(files []conventionFile) []string {
	copies := map[string][]string{}
	for _, file := range files {
		if platformFile(file) {
			continue
		}
		file.functions(func(function *ast.FuncDecl) {
			lines := file.fset.Position(function.End()).Line - file.fset.Position(function.Pos()).Line + 1
			if function.Recv != nil || lines < duplicateBodyMinLines {
				return
			}
			var text bytes.Buffer
			for _, node := range []any{function.Type, function.Body} {
				_ = printer.Fprint(&text, token.NewFileSet(), node)
				text.WriteByte('\n')
			}
			key := strings.Join(strings.Fields(text.String()), " ")
			copies[key] = append(copies[key], file.at(function)+" "+function.Name.Name)
		})
	}
	var violations []string
	for _, places := range copies {
		if len(places) > 1 {
			sort.Strings(places)
			violations = append(violations, "identical functions: "+strings.Join(places, ", "))
		}
	}
	sort.Strings(violations)
	return violations
}

// platformFile reports a file whose name or build constraint picks a platform.
func platformFile(file conventionFile) bool {
	name := strings.TrimSuffix(filepath.Base(file.path), ".go")
	for _, suffix := range []string{"_linux", "_darwin", "_unix", "_other"} {
		if strings.HasSuffix(name, suffix) {
			return true
		}
	}
	return false
}

// cleanupTestContexts finds a deadline derived straight from t.Context() inside
// a Cleanup function, where that context is already canceled.
func cleanupTestContexts(files []conventionFile) []string {
	var violations []string
	for _, file := range files {
		ast.Inspect(file.ast, func(node ast.Node) bool {
			cleanup, ok := node.(*ast.CallExpr)
			if !ok || len(cleanup.Args) != 1 {
				return true
			}
			selector, ok := cleanup.Fun.(*ast.SelectorExpr)
			if !ok || selector.Sel.Name != "Cleanup" {
				return true
			}
			function, ok := cleanup.Args[0].(*ast.FuncLit)
			if !ok {
				return true
			}
			ast.Inspect(function.Body, func(node ast.Node) bool {
				call, ok := node.(*ast.CallExpr)
				if !ok || len(call.Args) == 0 || !isCall(call, "context", "WithTimeout") && !isCall(call, "context", "WithDeadline") {
					return true
				}
				parent, ok := call.Args[0].(*ast.CallExpr)
				if !ok {
					return true
				}
				if source, ok := parent.Fun.(*ast.SelectorExpr); ok && source.Sel.Name == "Context" && len(parent.Args) == 0 {
					violations = append(violations, file.at(call)+": a Cleanup waits on the test context")
				}
				return true
			})
			return true
		})
	}
	return violations
}
