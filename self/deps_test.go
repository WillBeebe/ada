package self_test

import (
	"fmt"
	"go/parser"
	"go/token"
	"io/fs"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
)

const (
	adaModulePath  = "github.com/WillBeebe/ada"
	selfImportPath = "github.com/WillBeebe/ada/self"
)

var forbiddenStdlibInSelf = []string{
	"os/exec",
	"os/signal",
	"net",
	"database/sql",
	"plugin",
	"syscall",
	"unsafe",
	"runtime/cgo",
	"C",
}

var testOnlySelfInternal = []string{
	selfImportPath + "/internal/testscenario",
	selfImportPath + "/internal/testproviders",
}

// TestDependencyBoundaries enforces C21 static import direction and purity rules
// across the ada module without invoking os/exec.
func TestDependencyBoundaries(t *testing.T) {
	adaRoot, err := filepath.Abs("..")
	if err != nil {
		t.Fatalf("abs ada root: %v", err)
	}
	if _, err := os.Stat(filepath.Join(adaRoot, "go.mod")); err != nil {
		t.Fatalf("expected ada/go.mod at %s: %v", adaRoot, err)
	}
	if errs := checkAdaModuleBoundaries(adaRoot); len(errs) > 0 {
		t.Fatalf("dependency boundary violations:\n- %s", strings.Join(errs, "\n- "))
	}
}

func TestDependencyBoundaryCheckerCatchesViolations(t *testing.T) {
	cases := []struct {
		name  string
		files map[string]string
		want  string
	}{
		{
			name: "self_prod_imports_os_exec",
			files: map[string]string{
				"go.mod":      "module github.com/WillBeebe/ada\n\ngo 1.26.0\n",
				"self/bad.go": "package self\nimport _ \"os/exec\"\n",
			},
			want: "os/exec",
		},
		{
			name: "self_prod_imports_net_http",
			files: map[string]string{
				"go.mod":      "module github.com/WillBeebe/ada\n\ngo 1.26.0\n",
				"self/bad.go": "package self\nimport _ \"net/http\"\n",
			},
			want: "net/http",
		},
		{
			name: "self_prod_imports_database_sql",
			files: map[string]string{
				"go.mod":      "module github.com/WillBeebe/ada\n\ngo 1.26.0\n",
				"self/bad.go": "package self\nimport _ \"database/sql\"\n",
			},
			want: "database/sql",
		},
		{
			name: "self_prod_imports_root_ada",
			files: map[string]string{
				"go.mod":      "module github.com/WillBeebe/ada\n\ngo 1.26.0\n",
				"self/bad.go": "package self\nimport _ \"github.com/WillBeebe/ada\"\n",
			},
			want: "external or disallowed import",
		},
		{
			name: "self_prod_imports_external_mater",
			files: map[string]string{
				"go.mod":      "module github.com/WillBeebe/ada\n\ngo 1.26.0\n",
				"self/bad.go": "package self\nimport _ \"github.com/WillBeebe/mater/memory\"\n",
			},
			want: "external or disallowed import",
		},
		{
			name: "self_prod_imports_testscenario",
			files: map[string]string{
				"go.mod":      "module github.com/WillBeebe/ada\n\ngo 1.26.0\n",
				"self/bad.go": "package self\nimport _ \"github.com/WillBeebe/ada/self/internal/testscenario\"\n",
			},
			want: "test-only",
		},
		{
			name: "obligation_imports_self",
			files: map[string]string{
				"go.mod":        "module github.com/WillBeebe/ada\n\ngo 1.26.0\n",
				"obligation.go": "package ada\nimport _ \"github.com/WillBeebe/ada/self\"\n",
			},
			want: "authorization/execution",
		},
		{
			name: "tatrix_imports_self",
			files: map[string]string{
				"go.mod":         "module github.com/WillBeebe/ada\n\ngo 1.26.0\n",
				"tatrix/gate.go": "package tatrix\nimport _ \"github.com/WillBeebe/ada/self\"\n",
			},
			want: "authorization/execution",
		},
		{
			name: "runtime_imports_catena_labs",
			files: map[string]string{
				"go.mod":            "module github.com/WillBeebe/ada\n\ngo 1.26.0\n",
				"cmd/ada/runner.go": "package main\nimport _ \"github.com/WillBeebe/catena-labs/exp\"\n",
			},
			want: "catena-labs",
		},
		{
			name: "gomod_has_replace_directive",
			files: map[string]string{
				"go.mod": "module github.com/WillBeebe/ada\n\ngo 1.26.0\n\nreplace example.com/a => ../a\n",
			},
			want: "replace",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			for rel, content := range tc.files {
				full := filepath.Join(dir, rel)
				if err := os.MkdirAll(filepath.Dir(full), 0o755); err != nil {
					t.Fatal(err)
				}
				if err := os.WriteFile(full, []byte(content), 0o600); err != nil {
					t.Fatal(err)
				}
			}
			errs := checkAdaModuleBoundaries(dir)
			joined := strings.Join(errs, "\n")
			if !strings.Contains(joined, tc.want) {
				t.Fatalf("expected violation containing %q, got: %q", tc.want, joined)
			}
		})
	}
}

func checkAdaModuleBoundaries(adaRoot string) []string {
	var violations []string
	if raw, err := os.ReadFile(filepath.Join(adaRoot, "go.mod")); err == nil {
		for idx, line := range strings.Split(string(raw), "\n") {
			trimmed := strings.TrimSpace(line)
			if strings.HasPrefix(trimmed, "//") {
				continue
			}
			if trimmed == "replace (" || strings.HasPrefix(trimmed, "replace ") || strings.HasPrefix(trimmed, "replace\t") {
				violations = append(violations, fmt.Sprintf("go.mod:%d contains disallowed replace directive", idx+1))
			}
		}
	}

	fset := token.NewFileSet()
	_ = filepath.WalkDir(adaRoot, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			violations = append(violations, fmt.Sprintf("walk %s: %v", path, err))
			return nil
		}
		if d.IsDir() {
			name := d.Name()
			if name == ".git" || name == "testdata" || name == "vendor" {
				return filepath.SkipDir
			}
			return nil
		}
		if !strings.HasSuffix(d.Name(), ".go") {
			return nil
		}
		rel, err := filepath.Rel(adaRoot, path)
		if err != nil {
			return nil
		}
		rel = filepath.ToSlash(rel)
		isTest := strings.HasSuffix(rel, "_test.go")
		parsed, err := parser.ParseFile(fset, path, nil, parser.ImportsOnly)
		if err != nil {
			violations = append(violations, fmt.Sprintf("%s: parse error: %v", rel, err))
			return nil
		}
		inSelf := rel == "self" || strings.HasPrefix(rel, "self/")
		inSelfInternal := strings.HasPrefix(rel, "self/internal/")
		inTestHelperPkg := strings.HasPrefix(rel, "self/internal/testscenario/") || strings.HasPrefix(rel, "self/internal/testproviders/")

		for _, spec := range parsed.Imports {
			imp, uerr := strconv.Unquote(spec.Path.Value)
			if uerr != nil {
				continue
			}
			if !isTest && strings.Contains(imp, "catena-labs") {
				violations = append(violations, fmt.Sprintf("%s imports forbidden catena-labs package %q", rel, imp))
			}
			if !isTest && !inTestHelperPkg && matchesAnyPrefix(imp, testOnlySelfInternal) {
				violations = append(violations, fmt.Sprintf("%s imports test-only package %q", rel, imp))
			}
			if inSelf {
				if isTest {
					if matchesAnyPrefix(imp, []string{"os/exec", "net", "database/sql", "plugin", "C"}) ||
						imp == adaModulePath ||
						strings.Contains(imp, "catena-labs") ||
						strings.HasPrefix(imp, "github.com/WillBeebe/nectere") ||
						strings.HasPrefix(imp, "github.com/WillBeebe/eventum") ||
						strings.HasPrefix(imp, "github.com/WillBeebe/pgwire") ||
						strings.HasPrefix(imp, "github.com/WillBeebe/mater") {
						violations = append(violations, fmt.Sprintf("%s imports disallowed package %q in self test", rel, imp))
					}
					continue
				}
				if matchesAnyPrefix(imp, forbiddenStdlibInSelf) {
					violations = append(violations, fmt.Sprintf("%s imports forbidden stdlib package %q", rel, imp))
				}
				if !inTestHelperPkg && imp == "testing" {
					violations = append(violations, fmt.Sprintf("%s imports testing in non-test file", rel))
				}
				if !isStdlib(imp) && !strings.HasPrefix(imp, selfImportPath+"/internal/") {
					violations = append(violations, fmt.Sprintf("%s has external or disallowed import %q", rel, imp))
				}
				if inSelfInternal && imp == selfImportPath {
					violations = append(violations, fmt.Sprintf("%s cyclically imports %q", rel, imp))
				}
				continue
			}
			if !isTest && isAuthOrExecPath(rel) && isSelfImport(imp) {
				violations = append(violations, fmt.Sprintf("%s (authorization/execution boundary) imports %q", rel, imp))
			}
		}
		return nil
	})
	return violations
}

func isStdlib(imp string) bool {
	if imp == "" {
		return false
	}
	first, _, _ := strings.Cut(imp, "/")
	return !strings.Contains(first, ".") && imp != "C"
}

func matchesAnyPrefix(imp string, prefixes []string) bool {
	for _, p := range prefixes {
		if imp == p || strings.HasPrefix(imp, p+"/") {
			return true
		}
	}
	return false
}

func isSelfImport(imp string) bool {
	return imp == selfImportPath ||
		strings.HasPrefix(imp, selfImportPath+"/") ||
		imp == adaModulePath+"/adapters/self" ||
		strings.HasPrefix(imp, adaModulePath+"/adapters/self/")
}

func isAuthOrExecPath(rel string) bool {
	switch rel {
	case "obligation.go", "store.go":
		return true
	}
	for _, p := range []string{"tatrix/", "adapters/tatrix/", "adapters/eventum/", "adapters/nectere/", "adapters/internal/"} {
		if strings.HasPrefix(rel, p) {
			return true
		}
	}
	return false
}
