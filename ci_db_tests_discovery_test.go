package panewire

import (
	"fmt"
	"go/ast"
	"go/build"
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"
	"unicode"
	"unicode/utf8"
)

// This test is also run by scripts/ci-db-tests.sh as a single-file package,
// so discovering tests does not require building the application or opening a DB.
func TestDBTestsPrintBackendPattern(t *testing.T) {
	names, err := discoverBackendTests(".")
	if err != nil {
		t.Fatal(err)
	}
	if len(names) == 0 {
		t.Fatal("no backend tests discovered")
	}
	for i, name := range names {
		names[i] = regexp.QuoteMeta(name)
	}
	fmt.Printf("backend-pattern: ^(%s)$\n", strings.Join(names, "|"))
}

func discoverBackendTests(dir string) ([]string, error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, err
	}
	var files []*ast.File
	fset := token.NewFileSet()
	for _, entry := range entries {
		name := entry.Name()
		if entry.IsDir() || !strings.HasSuffix(name, "_test.go") {
			continue
		}
		active, err := build.Default.MatchFile(dir, name)
		if err != nil {
			return nil, err
		}
		if !active {
			continue
		}
		file, err := parser.ParseFile(fset, filepath.Join(dir, name), nil, 0)
		if err != nil {
			return nil, err
		}
		if file.Name.Name == "panewire" {
			files = append(files, file)
		}
	}

	// Walk backwards from the backend helpers. Function references count
	// because tests can pass helpers as callbacks as well as call them.
	callers := make(map[string][]string)
	tests := make(map[string]bool)
	for _, file := range files {
		for _, decl := range file.Decls {
			fn, ok := decl.(*ast.FuncDecl)
			if !ok || fn.Recv != nil || fn.Body == nil {
				continue
			}
			name := fn.Name.Name
			if rest, ok := strings.CutPrefix(name, "Test"); ok && name != "TestMain" {
				next, _ := utf8.DecodeRuneInString(rest)
				tests[name] = !unicode.IsLower(next)
			}
			selectors := make(map[*ast.Ident]bool)
			ast.Inspect(fn.Body, func(node ast.Node) bool {
				switch node := node.(type) {
				case *ast.SelectorExpr:
					selectors[node.Sel] = true
				case *ast.Ident:
					if !selectors[node] && (node.Obj == nil || node.Obj.Kind == ast.Fun) {
						callers[node.Name] = append(callers[node.Name], name)
					}
				}
				return true
			})
		}
	}

	var names []string
	seen := make(map[string]bool)
	queue := []string{"forEachLaneInboxBackend", "laneInboxBackends"}
	for len(queue) > 0 {
		name := queue[0]
		queue = queue[1:]
		if seen[name] {
			continue
		}
		seen[name] = true
		if tests[name] {
			names = append(names, name)
		}
		queue = append(queue, callers[name]...)
	}
	slices.Sort(names)
	return names, nil
}
