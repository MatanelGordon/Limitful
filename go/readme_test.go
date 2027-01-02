package limitful_test

import (
	"bytes"
	"go/ast"
	"go/doc"
	"go/format"
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
)

var goBlock = regexp.MustCompile("(?ms)^```go\n(.*?)^```$")

// Every Go block of a README is code that the compiler and the examples check. A
// whole program is one of the examples, as pkg.go.dev shows it. Any other
// block is a run of lines from an example file of the same module. The adapter
// modules are covered too, where they are present.
func TestReadmesShowTestedCode(t *testing.T) {
	readmes, err := filepath.Glob("*/README.md")
	if err != nil {
		t.Fatal(err)
	}
	for _, readme := range append(readmes, "README.md") {
		t.Run(filepath.ToSlash(readme), func(t *testing.T) {
			text, err := os.ReadFile(readme)
			if err != nil {
				t.Fatal(err)
			}
			programs, files := examplesIn(t, filepath.Dir(readme))
			blocks := goBlock.FindAllStringSubmatch(unixLines(text), -1)
			if len(blocks) == 0 {
				t.Error("no Go code found")
			}
			for _, block := range blocks {
				code, tested := unindented(block[1]), false
				if strings.HasPrefix(code, "package main\n") {
					tested = programs[code]
				} else {
					for _, file := range files {
						tested = tested || strings.Contains(file, "\n"+code)
					}
				}
				if !tested {
					t.Errorf("this code is in no example:\n%s", code)
				}
			}
		})
	}
}

// examplesIn returns the examples of a folder as whole programs, and the text of
// the files they are in.
func examplesIn(t *testing.T, folder string) (programs map[string]bool, files []string) {
	t.Helper()
	paths, err := filepath.Glob(filepath.Join(folder, "*example_test.go"))
	if err != nil {
		t.Fatal(err)
	}
	set := token.NewFileSet()
	var parsed []*ast.File
	for _, path := range paths {
		text, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		file, err := parser.ParseFile(set, path, text, parser.ParseComments)
		if err != nil {
			t.Fatal(err)
		}
		parsed = append(parsed, file)
		files = append(files, unindented(unixLines(text)))
	}
	programs = make(map[string]bool)
	for _, example := range doc.Examples(parsed...) {
		if example.Play == nil {
			continue
		}
		var program bytes.Buffer
		if err := format.Node(&program, set, example.Play); err != nil {
			t.Fatal(err)
		}
		programs[unindented(program.String())] = true
	}
	return programs, files
}

// unindented removes the indentation, so that a part of a function compares equal
// to the same lines at the left margin.
func unindented(code string) string {
	lines := strings.Split(code, "\n")
	for i, line := range lines {
		lines[i] = strings.TrimLeft(line, "\t")
	}
	return strings.Join(lines, "\n")
}

func unixLines(text []byte) string { return strings.ReplaceAll(string(text), "\r\n", "\n") }
