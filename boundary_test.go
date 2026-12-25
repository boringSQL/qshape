package qshape

import (
	"go/ast"
	"go/parser"
	"go/token"
	"io/fs"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
)

const pgQueryImport = "github.com/pganalyze/pg_query_go/v6"

func TestParserImportBoundary(t *testing.T) {
	fset := token.NewFileSet()
	rootImports := map[string]bool{}
	var rootHasParser bool

	err := filepath.WalkDir(".", func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() {
			if path != "." && (strings.HasPrefix(d.Name(), ".") || d.Name() == "bin" || d.Name() == "dist") {
				return filepath.SkipDir
			}
			return nil
		}
		if !strings.HasSuffix(path, ".go") {
			return nil
		}
		rel := filepath.ToSlash(path)
		file, err := parser.ParseFile(fset, path, nil, parser.ImportsOnly)
		if err != nil {
			return err
		}
		isTest := strings.HasSuffix(rel, "_test.go")
		for _, spec := range file.Imports {
			imp, err := strconv.Unquote(spec.Path.Value)
			if err != nil {
				return err
			}
			if imp == pgQueryImport && !strings.HasPrefix(rel, "internal/pgparse/") {
				t.Errorf("%s imports pg_query directly; only internal/pgparse may", rel)
			}
			if !strings.Contains(rel, "/") && !isTest {
				rootImports[imp] = true
				if imp == "github.com/boringsql/qshape/internal/pgparse" {
					rootHasParser = true
				}
			}
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}

	for _, forbidden := range []string{
		"github.com/jackc/pgx/v5",
		"github.com/spf13/cobra",
		pgQueryImport,
	} {
		if rootImports[forbidden] {
			t.Errorf("root qshape package must not import %s", forbidden)
		}
	}
	if !rootHasParser {
		t.Error("root qshape package must use internal/pgparse")
	}
}

func TestTagsBoundary(t *testing.T) {
	fset := token.NewFileSet()
	err := filepath.WalkDir("tags", func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() {
			return nil
		}
		rel := filepath.ToSlash(path)
		if ext := filepath.Ext(path); ext != ".go" {
			t.Errorf("%s is not Go source; tags must stay CGO-free", rel)
			return nil
		}
		file, err := parser.ParseFile(fset, path, nil, parser.ImportsOnly)
		if err != nil {
			return err
		}
		for _, spec := range file.Imports {
			imp, err := strconv.Unquote(spec.Path.Value)
			if err != nil {
				return err
			}
			switch {
			case imp == "C":
				t.Errorf("%s imports C; tags must stay CGO-free", rel)
			case imp == pgQueryImport:
				t.Errorf("%s imports pg_query; tags must stay CGO-free", rel)
			case strings.HasPrefix(imp, "github.com/boringsql/qshape"):
				t.Errorf("%s imports root/internal package %s", rel, imp)
			}
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
}

func TestRootExportsNoParserTypes(t *testing.T) {
	fset := token.NewFileSet()
	entries, err := filepath.Glob("*.go")
	if err != nil {
		t.Fatal(err)
	}
	usesParser := func(n ast.Node) bool {
		found := false
		ast.Inspect(n, func(node ast.Node) bool {
			sel, ok := node.(*ast.SelectorExpr)
			if !ok {
				return true
			}
			ident, ok := sel.X.(*ast.Ident)
			if ok && ident.Name == "pgparse" {
				found = true
				return false
			}
			return true
		})
		return found
	}
	for _, path := range entries {
		if strings.HasSuffix(path, "_test.go") {
			continue
		}
		file, err := parser.ParseFile(fset, path, nil, 0)
		if err != nil {
			t.Fatal(err)
		}
		for _, decl := range file.Decls {
			fn, ok := decl.(*ast.FuncDecl)
			if !ok || !fn.Name.IsExported() {
				continue
			}
			if usesParser(fn.Type) {
				t.Errorf("%s: exported function %s exposes parser types", path, fn.Name.Name)
			}
		}
		for _, decl := range file.Decls {
			gen, ok := decl.(*ast.GenDecl)
			if !ok {
				continue
			}
			for _, spec := range gen.Specs {
				ts, ok := spec.(*ast.TypeSpec)
				if !ok || !ts.Name.IsExported() {
					continue
				}
				uses := false
				if st, ok := ts.Type.(*ast.StructType); ok {
					for _, field := range st.Fields.List {
						exported := len(field.Names) == 0
						for _, name := range field.Names {
							if name.IsExported() {
								exported = true
							}
						}
						if exported && usesParser(field.Type) {
							uses = true
						}
					}
				} else {
					uses = usesParser(ts.Type)
				}
				if uses {
					t.Errorf("%s: exported type %s exposes parser types", path, ts.Name.Name)
				}
			}
		}
	}
}
