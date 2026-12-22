package panewire

import (
	"fmt"
	"go/ast"
	"go/build"
	"go/parser"
	"go/token"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
	"unicode"
	"unicode/utf8"
)

// This test is also run by scripts/ci-db-tests.sh as a single-file package,
// so discovering tests does not require building the application or opening a DB.
// PANEWIRE_DBTESTS_TAGS holds the build tags of the go test step (comma
// separated) and PANEWIRE_DBTESTS_DIR the source tree, "." when unset.
func TestDBTestsPrintBackendPattern(t *testing.T) {
	dir := os.Getenv("PANEWIRE_DBTESTS_DIR")
	if dir == "" {
		dir = "."
	}
	tags := strings.FieldsFunc(os.Getenv("PANEWIRE_DBTESTS_TAGS"), func(r rune) bool { return r == ',' })
	found, err := discoverBackendTestFiles(dir, tags...)
	if err != nil {
		t.Fatal(err)
	}
	for _, name := range slices.Sorted(maps.Keys(found)) {
		fmt.Printf("backend-test: %s %s\n", name, found[name])
	}
}

func discoverBackendTests(dir string, tags ...string) ([]string, error) {
	found, err := discoverBackendTestFiles(dir, tags...)
	if err != nil {
		return nil, err
	}
	return slices.Sorted(maps.Keys(found)), nil
}

// discoverBackendTestFiles maps each backend test to the file that declares it.
func discoverBackendTestFiles(dir string, tags ...string) (map[string]string, error) {
	return discoverTestFilesReaching(dir, tags, "forEachLaneInboxBackend", "laneInboxBackends", "forEachHubInboxStorage")
}

// discoverTestFilesReaching maps each test that reaches one of from to the file
// that declares it. An entry of from is a function name, or a quoted string,
// which stands for every function holding that string, as a literal or through
// a constant.
func discoverTestFilesReaching(dir string, tags []string, from ...string) (map[string]string, error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, err
	}
	buildContext := build.Default
	buildContext.BuildTags = append(slices.Clone(buildContext.BuildTags), tags...)
	var files []*ast.File
	fileNames := make(map[*ast.File]string)
	fset := token.NewFileSet()
	for _, entry := range entries {
		name := entry.Name()
		if entry.IsDir() || !strings.HasSuffix(name, "_test.go") {
			continue
		}
		active, err := buildContext.MatchFile(dir, name)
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
			fileNames[file] = name
		}
	}

	// A method is known here by its name alone: a use of x.M counts as a use
	// of every method named M in the test package, whatever x is. That can
	// find a test too many, never one too few. The leading dot keeps methods
	// apart from functions of the same name.
	methods := make(map[string]bool)
	for _, file := range files {
		for _, decl := range file.Decls {
			if fn, ok := decl.(*ast.FuncDecl); ok && fn.Recv != nil {
				methods[fn.Name.Name] = true
			}
		}
	}

	constants := make(map[string]string)
	for _, file := range files {
		for _, decl := range file.Decls {
			if gen, ok := decl.(*ast.GenDecl); ok && gen.Tok == token.CONST {
				for _, spec := range gen.Specs {
					value := spec.(*ast.ValueSpec)
					for i, expr := range value.Values {
						if quoted, ok := quotedString(expr); ok && i < len(value.Names) {
							constants[value.Names[i].Name] = quoted
						}
					}
				}
			}
		}
	}

	// Walk backwards from the start points. Function references count
	// because tests can pass helpers as callbacks as well as call them.
	callers := make(map[string][]string)
	tests := make(map[string]string)
	for _, file := range files {
		for _, decl := range file.Decls {
			fn, ok := decl.(*ast.FuncDecl)
			if !ok || fn.Body == nil {
				continue
			}
			name := fn.Name.Name
			if fn.Recv != nil {
				name = "." + name
			} else if rest, ok := strings.CutPrefix(name, "Test"); ok && name != "TestMain" {
				if next, _ := utf8.DecodeRuneInString(rest); !unicode.IsLower(next) {
					tests[name] = fileNames[file]
				}
			}
			selectors := make(map[*ast.Ident]bool)
			ast.Inspect(fn.Body, func(node ast.Node) bool {
				switch node := node.(type) {
				case *ast.SelectorExpr:
					selectors[node.Sel] = true
					if methods[node.Sel.Name] {
						callers["."+node.Sel.Name] = append(callers["."+node.Sel.Name], name)
					}
				case *ast.Ident:
					if !selectors[node] && (node.Obj == nil || node.Obj.Kind == ast.Fun) {
						callers[node.Name] = append(callers[node.Name], name)
					}
					if quoted, ok := constants[node.Name]; ok && !selectors[node] && (node.Obj == nil || node.Obj.Kind == ast.Con) {
						callers[quoted] = append(callers[quoted], name)
					}
				case *ast.BasicLit:
					if quoted, ok := quotedString(node); ok {
						callers[quoted] = append(callers[quoted], name)
					}
				}
				return true
			})
		}
	}

	found := make(map[string]string)
	seen := make(map[string]bool)
	queue := slices.Clone(from)
	for len(queue) > 0 {
		name := queue[0]
		queue = queue[1:]
		if seen[name] {
			continue
		}
		seen[name] = true
		if file, ok := tests[name]; ok {
			found[name] = file
		}
		queue = append(queue, callers[name]...)
	}
	return found, nil
}

// quotedString returns a string literal in the one quoted form the walk uses.
func quotedString(expr ast.Expr) (string, bool) {
	literal, ok := expr.(*ast.BasicLit)
	if !ok || literal.Kind != token.STRING {
		return "", false
	}
	value, err := strconv.Unquote(literal.Value)
	return strconv.Quote(value), err == nil
}
