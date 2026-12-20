package main

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// TestPipeline proves the harness can fail: one good block, one gofmt
// failure, one type error, one wrong example output, one construction that
// omits a required setting and one marked fragment.
func TestPipeline(t *testing.T) {
	blocks, err := extract("testdata")
	if err != nil {
		t.Fatal(err)
	}
	if len(blocks) != 6 {
		t.Fatalf("extracted %d go blocks, want 6", len(blocks))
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
	checkRequired(blocks)
	vetAll(gen, blocks)
	runExamples(gen, blocks)
	want := []string{"", "gofmt -l", "go vet", "", "go test (example output)", "required settings"}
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

// TestRequiredSettings pins each rule: both the grouped literal and the bare
// constructor in the fixture are reported, and spread options are searched
// across the file.
func TestRequiredSettings(t *testing.T) {
	blocks, err := extract("testdata")
	if err != nil {
		t.Fatal(err)
	}
	got := requiredProblems("fixture.go", blocks[5].Source)
	if len(got) != 2 || !strings.Contains(got[0], "Group literal needs MaxQueued") ||
		!strings.Contains(got[1], "NewRateController needs WithMaxQueued") {
		t.Fatalf("problems = %q", got)
	}
	spread := `package examples

import "github.com/MatanelGordon/Limitful/go"

var defaults = []limitful.RateOption{limitful.WithMaxQueued(10)}

func gate() (*limitful.RateController, error) {
	return limitful.NewRateController(8, defaults...)
}

func retry() error {
	return limitful.RetryDo(nil, nil, limitful.WithAttempts(2))
}
`
	got = requiredProblems("spread.go", spread)
	if len(got) != 1 || !strings.Contains(got[0], "RetryDo needs WithDelay or WithBackoff") {
		t.Fatalf("problems = %q", got)
	}
}
