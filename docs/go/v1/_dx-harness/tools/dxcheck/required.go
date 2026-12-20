package main

import (
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"slices"
	"strings"
)

// Settings whose portable default is Undecided are required in Go until the
// owner decides (decisions.md GO-004). The stub cannot express "required
// variadic option" in the type system, so this check enforces it on every
// example instead: an example that omits one would fail at construction.
//
// Each entry lists alternatives; any one of them satisfies the requirement.
var requiredOptions = map[string][][]string{
	"NewRateController":               {{"WithMaxQueued"}},
	"NewThroughputController":         {{"WithMaxQueued"}},
	"ConcurrencyGroup":                {{"WithMaxQueued"}},
	"ThroughputGroup":                 {{"WithMaxQueued"}},
	"NewAsyncAccumulator":             {{"WithMaxQueued"}, {"WithMaxBatchSize"}, {"WithAccumulationInterval"}},
	"NewAsyncAccumulatorWith":         {{"WithMaxQueued"}, {"WithMaxBatchSize"}, {"WithAccumulationInterval"}},
	"NewWeightedAsyncAccumulator":     {{"WithMaxQueued"}, {"WithAccumulationInterval"}, {"WithOverMax"}},
	"NewWeightedAsyncAccumulatorWith": {{"WithMaxQueued"}, {"WithAccumulationInterval"}, {"WithOverMax"}},
	"NewDeferredRetryQueue":           {{"WithMaxQueued"}, {"WithAttempts"}, {"WithDelay", "WithBackoff"}},
	"Retry":                           {{"WithAttempts"}, {"WithDelay", "WithBackoff"}},
	"RetryDo":                         {{"WithAttempts"}, {"WithDelay", "WithBackoff"}},
}

// requiredGroupFields applies to every limitful.Group[I] literal.
var requiredGroupFields = []string{"MaxQueued"}

// limitfulName returns the selected identifier when expr is limitful.Name,
// limitful.Name[T] or limitful.Name[T, U].
func limitfulName(expr ast.Expr) (string, bool) {
	switch e := expr.(type) {
	case *ast.IndexExpr:
		return limitfulName(e.X)
	case *ast.IndexListExpr:
		return limitfulName(e.X)
	case *ast.SelectorExpr:
		if id, ok := e.X.(*ast.Ident); ok && id.Name == "limitful" {
			return e.Sel.Name, true
		}
	}
	return "", false
}

// mentions reports whether node contains a call or reference to limitful.<name>.
func mentions(node ast.Node, names []string) bool {
	found := false
	ast.Inspect(node, func(n ast.Node) bool {
		if found {
			return false
		}
		if sel, ok := n.(*ast.SelectorExpr); ok {
			if name, ok := limitfulName(sel); ok && slices.Contains(names, name) {
				found = true
			}
		}
		return !found
	})
	return found
}

func hasKey(lit *ast.CompositeLit, key string) bool {
	for _, elt := range lit.Elts {
		if kv, ok := elt.(*ast.KeyValueExpr); ok {
			if id, ok := kv.Key.(*ast.Ident); ok && id.Name == key {
				return true
			}
		}
	}
	return false
}

func isGroupType(expr ast.Expr) bool {
	name, ok := limitfulName(expr)
	return ok && name == "Group"
}

// requiredProblems parses one Go source and lists every construction that
// omits a setting the docs declare required while its default is Undecided.
func requiredProblems(filename, src string) []string {
	fset := token.NewFileSet()
	file, err := parser.ParseFile(fset, filename, src, parser.SkipObjectResolution)
	if err != nil {
		return nil // gofmt and go vet already report syntax errors.
	}
	var problems []string
	report := func(pos token.Pos, format string, args ...any) {
		line := fset.Position(pos).Line
		problems = append(problems, fmt.Sprintf("line %d: %s (required while the default is Undecided, GO-004)", line, fmt.Sprintf(format, args...)))
	}
	checkGroup := func(lit *ast.CompositeLit) {
		for _, field := range requiredGroupFields {
			if !hasKey(lit, field) {
				report(lit.Pos(), "limitful.Group literal needs %s", field)
			}
		}
	}
	ast.Inspect(file, func(n ast.Node) bool {
		switch x := n.(type) {
		case *ast.CallExpr:
			name, ok := limitfulName(x.Fun)
			if !ok {
				return true
			}
			for _, alternatives := range requiredOptions[name] {
				found := false
				if x.Ellipsis.IsValid() {
					found = mentions(file, alternatives) // options assembled elsewhere in this file
				}
				for _, arg := range x.Args {
					found = found || mentions(arg, alternatives)
				}
				if !found {
					report(x.Pos(), "limitful.%s needs %s", name, strings.Join(alternatives, " or "))
				}
			}
		case *ast.CompositeLit:
			if isGroupType(x.Type) {
				checkGroup(x)
				return true
			}
			if arr, ok := x.Type.(*ast.ArrayType); ok && isGroupType(arr.Elt) {
				for _, elt := range x.Elts {
					if lit, ok := elt.(*ast.CompositeLit); ok && lit.Type == nil {
						checkGroup(lit)
					}
				}
			}
		}
		return true
	})
	return problems
}

// requiredExempt pages are historical records: the review keeps the code a
// tester wrote against an earlier round.
var requiredExempt = map[string]bool{"dx-review.md": true}

func checkRequired(blocks []*block) {
	for _, b := range blocks {
		if b.Fragment || requiredExempt[b.Page] {
			continue
		}
		for _, p := range requiredProblems(b.ID+".go", b.Source) {
			b.Problems = append(b.Problems, "required settings: "+p)
		}
	}
}

func checkNewcomerRequired(dir string) bool {
	ok := true
	_ = filepath.WalkDir(dir, func(path string, d os.DirEntry, err error) error {
		if err != nil || d.IsDir() || !strings.HasSuffix(path, ".go") {
			return err
		}
		src, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		for _, p := range requiredProblems(path, string(src)) {
			fmt.Printf("FAIL newcomer %s: required settings: %s\n", path, p)
			ok = false
		}
		return nil
	})
	return ok
}
