package main

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// TestPipeline proves the harness can fail: one good block, one gofmt
// failure, one type error, one wrong example output, one marked fragment, one
// block that only compiles with the helper it names and has a test beside it,
// one test that the library fails, and one failing test that is marked as
// pending.
func TestPipeline(t *testing.T) {
	blocks, err := extract("testdata")
	if err != nil {
		t.Fatal(err)
	}
	if len(blocks) != 9 {
		t.Fatalf("extracted %d go blocks, want 9", len(blocks))
	}
	if !blocks[3].Fragment || blocks[3].Heading != "Marked fragment" {
		t.Fatalf("fragment not detected: %+v", blocks[3])
	}
	if blocks[0].Line != 5 {
		t.Fatalf("line = %d, want 5", blocks[0].Line)
	}
	if err := markPending(filepath.Join("testdata", "pending.txt"), blocks); err != nil {
		t.Fatal(err)
	}
	root, err := filepath.Abs(filepath.Join("..", ".."))
	if err != nil {
		t.Fatal(err)
	}
	gen := filepath.Join(root, "gen-selftest")
	t.Cleanup(func() { os.RemoveAll(gen) })
	if err := write(gen, "testdata", blocks); err != nil {
		t.Fatal(err)
	}
	gofmt := os.Getenv("DXCHECK_GOFMT")
	if gofmt == "" {
		gofmt = "gofmt"
	}
	if err := checkFormat(gofmt, gen, blocks); err != nil {
		t.Fatal(err)
	}
	if err := vetAll(gen, blocks); err != nil {
		t.Fatal(err)
	}
	ran, err := runTests(gen, blocks)
	if err != nil {
		t.Fatal(err)
	}
	if ran != 4 {
		t.Errorf("ran the tests of %d blocks, want 4", ran)
	}
	want := []string{"", "gofmt -l", "go vet", "", "go test", "", "", "limitful: closed", ""}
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
