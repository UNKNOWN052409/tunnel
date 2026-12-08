package main

import (
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"strings"
)

type deadCandidate struct {
	Path, Name string
	Start, End int
}

// An overapproximation: same-name identifiers anywhere, including tests, keep a
// declaration alive. Interface methods and generated/linkname hooks are retained.
// Candidates still require review and the full deletion gate before removal.
func deadCandidates(root string) ([]deadCandidate, error) {
	fset := token.NewFileSet()
	counts := map[string]int{}
	candidates := []deadCandidate{}
	err := filepath.WalkDir(filepath.Join(root, "pkg"), func(file string, entry os.DirEntry, err error) error {
		if err != nil || entry.IsDir() || !strings.HasSuffix(file, ".go") {
			return err
		}
		source, err := parser.ParseFile(fset, file, nil, parser.ParseComments)
		if err != nil {
			return err
		}
		ast.Inspect(source, func(node ast.Node) bool {
			if identifier, ok := node.(*ast.Ident); ok {
				counts[identifier.Name]++
			}
			return true
		})
		if strings.HasSuffix(file, "_test.go") || strings.Contains(source.Doc.Text(), "Code generated") {
			return nil
		}
		for _, declaration := range source.Decls {
			fn, ok := declaration.(*ast.FuncDecl)
			if !ok || fn.Name.IsExported() || fn.Name.Name == "init" || fn.Name.Name == "_" || hasDirective(fn.Doc) {
				continue
			}
			start := fn.Pos()
			if fn.Doc != nil {
				start = fn.Doc.Pos()
			}
			rel, err := filepath.Rel(root, file)
			if err != nil {
				return err
			}
			candidates = append(candidates, deadCandidate{Path: filepath.ToSlash(rel), Name: fn.Name.Name, Start: fset.Position(start).Offset, End: fset.Position(fn.End()).Offset})
		}
		return nil
	})
	dead := []deadCandidate{}
	for _, candidate := range candidates {
		if counts[candidate.Name] == 1 {
			dead = append(dead, candidate)
		}
	}
	return dead, err
}

func hasDirective(doc *ast.CommentGroup) bool {
	if doc == nil {
		return false
	}
	for _, comment := range doc.List {
		if strings.Contains(comment.Text, "go:") {
			return true
		}
	}
	return false
}
