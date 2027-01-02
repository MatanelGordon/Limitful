package main

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// TestPipeline proves the harness can fail: one good block, one gofmt
// failure, one type error, one wrong example output, one marked fragment, and
// one block that only compiles with the helper it names.
func TestPipeline(t *testing.T) {
	blocks, err := extract("testdata")
	if err != nil {
		t.Fatal(err)
	}
	if len(blocks) != 7 {
		t.Fatalf("extracted %d go blocks, want 7", len(blocks))
	}
	if !blocks[3].Fragment || blocks[3].Heading != "Marked fragment" {
		t.Fatalf("fragment not detected: %+v", blocks[3])
	}
	if blocks[0].Line != 5 {
		t.Fatalf("line = %d, want 5", blocks[0].Line)
	}
	root, err := filepath.Abs(filepath.Join("..", ".."))
	if err != nil {
		t.Fatal(err)
	}
	gen := filepath.Join(root, "gen-selftest")
	t.Cleanup(func() { os.RemoveAll(gen) })
	if err := write(gen, blocks); err != nil {
		t.Fatal(err)
	}
	gofmt := os.Getenv("DXCHECK_GOFMT")
	if gofmt == "" {
		gofmt = "gofmt"
	}
	checkFormat(gofmt, blocks)
	vetAll(gen, blocks)
	runExamples(gen, blocks)
	want := []string{"", "gofmt -l", "go vet", "", "go test (example output)", "", ""}
	for i, b := range blocks {
		got := strings.Join(b.Problems, "\n")
		if want[i] == "" && got != "" {
			t.Errorf("block %d (%s) unexpectedly failed:\n%s", i, b.Heading, got)
		}
		if want[i] != "" && !strings.Contains(got, want[i]) {
			t.Errorf("block %d (%s) = %q, want a %q failure", i, b.Heading, got, want[i])
		}
	}
}
