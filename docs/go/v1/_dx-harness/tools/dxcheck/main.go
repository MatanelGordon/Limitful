// Command dxcheck extracts every fenced go block from docs/go/v1/*.md,
// writes each to its own package under gen/, and checks it:
//
//  1. gofmt -l on the raw block (no autoformat, no import fixing);
//  2. go vet on the package (type-checks the block and its _test.go form);
//  3. for blocks that do not import Limitful and carry "// Output:",
//     go test -run '^Example' so the printed output is verified.
//
// Required settings are positional parameters (decisions.md GO-004), so the
// type check in step 2 is what enforces them.
//
// Blocks whose fence is directly preceded by "<!-- dx: fragment -->" are
// skipped and counted separately. A block after "<!-- dx: helper NAME -->"
// defines a helper; a block after "<!-- dx: uses NAME -->" is checked with a
// copy of it in the same package, so a page can call a helper that another
// page shows in full. An informational pass re-type-checks every
// block with the go1.26 toolchain (the documented API floor, language and std
// library) and lists the blocks that need go1.27. The last line is
// "checked=<n> passed=<n> failed=<n> skipped=<n>".
package main

import (
	"bufio"
	"bytes"
	"context"
	"flag"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"runtime"
	"slices"
	"strings"
	"sync"
)

type block struct {
	ID       string
	Page     string
	Line     int
	Heading  string
	Source   string
	Fragment bool
	Helper   string // the name this block defines for others
	Uses     string // the helper this block calls
	Shared   string // the source of that helper
	File     string
	Runnable bool
	Problems []string
}

func main() {
	docs := flag.String("docs", "", "docs/go/v1 directory")
	gen := flag.String("gen", "", "output directory inside the harness module")
	gofmt := flag.String("gofmt", "gofmt", "gofmt binary from the checking toolchain")
	newcomer := flag.String("newcomer", "", "optional newcomer program tree to vet and gofmt")
	lang126 := flag.Bool("lang126", true, "informational re-check with the API floor toolchain")
	floor := flag.String("floor", "go1.26.12", "toolchain for the informational floor pass (language and std API)")
	flag.Parse()
	if *docs == "" || *gen == "" {
		fmt.Fprintln(os.Stderr, "usage: dxcheck -docs DIR -gen DIR [-gofmt PATH] [-newcomer DIR]")
		os.Exit(2)
	}
	blocks, err := extract(*docs)
	if err != nil {
		fatal(err)
	}
	if err := write(*gen, blocks); err != nil {
		fatal(err)
	}
	checkFormat(*gofmt, blocks)
	vetAll(*gen, blocks)
	runExamples(*gen, blocks)

	checked, passed, failed, skipped := 0, 0, 0, 0
	for _, b := range blocks {
		if b.Fragment {
			skipped++
			continue
		}
		checked++
		if len(b.Problems) == 0 {
			passed++
			continue
		}
		failed++
		fmt.Printf("FAIL %s:%d § %s [%s]\n", b.Page, b.Line, b.Heading, b.ID)
		for _, p := range b.Problems {
			for _, l := range strings.Split(strings.TrimRight(p, "\n"), "\n") {
				fmt.Printf("    %s\n", l)
			}
		}
	}
	if *lang126 {
		langPass(*gen, *floor, blocks)
	}
	newcomerOK := true
	if *newcomer != "" {
		newcomerOK = checkNewcomer(*gofmt, *newcomer)
	}
	fmt.Printf("checked=%d passed=%d failed=%d skipped=%d\n", checked, passed, failed, skipped)
	if failed > 0 || !newcomerOK {
		os.Exit(1)
	}
}

func fatal(err error) {
	fmt.Fprintln(os.Stderr, "dxcheck:", err)
	os.Exit(2)
}

var (
	headingRE = regexp.MustCompile(`^(#{1,6})\s+(.*)$`)
	testRE    = regexp.MustCompile(`(?m)^func (Test|Example|Benchmark|Fuzz)\w*\(`)
	nonWord   = regexp.MustCompile(`[^a-z0-9]+`)
	markerRE  = regexp.MustCompile(`^<!-- dx: (helper|uses) (\w+) -->$`)
)

func extract(docs string) ([]*block, error) {
	pages, err := filepath.Glob(filepath.Join(docs, "*.md"))
	if err != nil {
		return nil, err
	}
	slices.Sort(pages)
	var out []*block
	for _, page := range pages {
		data, err := os.ReadFile(page)
		if err != nil {
			return nil, err
		}
		name := filepath.Base(page)
		stem := nonWord.ReplaceAllString(strings.ToLower(strings.TrimSuffix(name, ".md")), "_")
		var headings [7]string
		var prev string
		var cur *block
		var body strings.Builder
		fence := ""
		sc := bufio.NewScanner(bytes.NewReader(data))
		sc.Buffer(make([]byte, 1<<20), 1<<20)
		for n := 1; sc.Scan(); n++ {
			line := sc.Text()
			trimmed := strings.TrimSpace(line)
			if fence != "" {
				if strings.HasPrefix(trimmed, fence) && strings.Trim(trimmed, "`~") == "" {
					if cur != nil {
						cur.Source = body.String()
						out = append(out, cur)
					}
					cur, fence = nil, ""
					body.Reset()
				} else if cur != nil {
					body.WriteString(line)
					body.WriteByte('\n')
				}
				prev = line
				continue
			}
			if m := headingRE.FindStringSubmatch(line); m != nil {
				level := len(m[1])
				headings[level] = strings.TrimSpace(m[2])
				for i := level + 1; i < len(headings); i++ {
					headings[i] = ""
				}
			}
			if strings.HasPrefix(trimmed, "```") || strings.HasPrefix(trimmed, "~~~") {
				marker := trimmed[:3]
				info := strings.TrimSpace(strings.TrimLeft(trimmed, "`~"))
				fence = marker
				if lang, _, _ := strings.Cut(info, " "); lang == "go" || strings.HasPrefix(lang, "go,") {
					var hs []string
					for _, h := range headings[2:] {
						if h != "" {
							hs = append(hs, h)
						}
					}
					if len(hs) == 0 {
						hs = append(hs, headings[1])
					}
					cur = &block{
						ID:       fmt.Sprintf("%s_L%04d", stem, n),
						Page:     name,
						Line:     n,
						Heading:  strings.Join(hs, " › "),
						Fragment: strings.TrimSpace(prev) == "<!-- dx: fragment -->",
					}
					if m := markerRE.FindStringSubmatch(strings.TrimSpace(prev)); m != nil {
						if m[1] == "helper" {
							cur.Helper = m[2]
						} else {
							cur.Uses = m[2]
						}
					}
				}
			}
			prev = line
		}
		if err := sc.Err(); err != nil {
			return nil, err
		}
		if fence != "" {
			return nil, fmt.Errorf("%s: unterminated code fence", name)
		}
	}
	return out, link(out)
}

// link gives every block the source of the helper it uses.
func link(blocks []*block) error {
	helpers := map[string]string{}
	for _, b := range blocks {
		if b.Helper == "" {
			continue
		}
		if _, twice := helpers[b.Helper]; twice {
			return fmt.Errorf("%s:%d: helper %s is defined twice", b.Page, b.Line, b.Helper)
		}
		helpers[b.Helper] = b.Source
	}
	for _, b := range blocks {
		if b.Uses == "" {
			continue
		}
		source, ok := helpers[b.Uses]
		if !ok {
			return fmt.Errorf("%s:%d: unknown helper %s", b.Page, b.Line, b.Uses)
		}
		b.Shared = source
	}
	return nil
}

// writeSource writes the block, and its helper beside it, to dir.
func (b *block) writeSource(dir, file string) error {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return err
	}
	if b.Shared != "" {
		if err := os.WriteFile(filepath.Join(dir, "helper.go"), []byte(b.Shared), 0o644); err != nil {
			return err
		}
	}
	return os.WriteFile(filepath.Join(dir, file), []byte(b.Source), 0o644)
}

func write(gen string, blocks []*block) error {
	if filepath.Base(gen) != "gen" && filepath.Base(gen) != "gen-selftest" {
		return fmt.Errorf("expected a harness generation directory, got %q", gen)
	}
	if len(blocks) == 0 {
		return fmt.Errorf("no Go examples found")
	}
	if err := os.RemoveAll(gen); err != nil {
		return err
	}
	for _, b := range blocks {
		if b.Fragment {
			continue
		}
		dir := filepath.Join(gen, b.ID)
		file := "block.go"
		if testRE.MatchString(b.Source) {
			file = "block_test.go"
		}
		b.File = filepath.Join(dir, file)
		b.Runnable = strings.Contains(b.Source, "// Output:") &&
			!strings.Contains(b.Source, `"github.com/MatanelGordon/Limitful/go`)
		if err := b.writeSource(dir, file); err != nil {
			return err
		}
	}
	return nil
}

func checkFormat(gofmt string, blocks []*block) {
	for _, b := range blocks {
		if b.Fragment {
			continue
		}
		out, err := exec.Command(gofmt, "-l", b.File).CombinedOutput()
		if err != nil {
			b.Problems = append(b.Problems, "gofmt: "+string(out))
			continue
		}
		if len(bytes.TrimSpace(out)) != 0 {
			diff, _ := exec.Command(gofmt, "-d", b.File).CombinedOutput()
			b.Problems = append(b.Problems, "gofmt -l reports the raw block:\n"+trimDiff(string(diff)))
		}
	}
}

func trimDiff(d string) string {
	lines := strings.Split(d, "\n")
	if len(lines) > 30 {
		lines = append(lines[:30], "...")
	}
	return strings.Join(lines, "\n")
}

func goCmd(dir string, args ...string) (string, error) {
	return goCmdEnv(dir, nil, args...)
}

func goCmdEnv(dir string, env []string, args ...string) (string, error) {
	cmd := exec.CommandContext(context.Background(), "go", args...)
	cmd.Dir = dir
	if env != nil {
		cmd.Env = append(os.Environ(), env...)
	}
	out, err := cmd.CombinedOutput()
	return string(out), err
}

func parallel(blocks []*block, fn func(*block)) {
	var wg sync.WaitGroup
	sem := make(chan struct{}, runtime.NumCPU())
	for _, b := range blocks {
		if b.Fragment {
			continue
		}
		wg.Go(func() {
			sem <- struct{}{}
			defer func() { <-sem }()
			fn(b)
		})
	}
	wg.Wait()
}

func harnessRoot(gen string) string { return filepath.Dir(gen) }

func vetAll(gen string, blocks []*block) {
	root := harnessRoot(gen)
	parallel(blocks, func(b *block) {
		rel := "./" + filepath.ToSlash(filepath.Join(filepath.Base(gen), b.ID))
		if out, err := goCmd(root, "vet", rel); err != nil {
			b.Problems = append(b.Problems, "go vet:\n"+out)
		}
	})
}

func runExamples(gen string, blocks []*block) {
	root := harnessRoot(gen)
	parallel(blocks, func(b *block) {
		if !b.Runnable || len(b.Problems) != 0 {
			return
		}
		rel := "./" + filepath.ToSlash(filepath.Join(filepath.Base(gen), b.ID))
		if out, err := goCmd(root, "test", "-count=1", "-run", "^Example", rel); err != nil {
			b.Problems = append(b.Problems, "go test (example output):\n"+out)
		}
	})
}

// langPass copies the generated tree into a throwaway module whose go
// directive is 1.26.0, type-checks it with the floor toolchain (so both the
// language version and the standard library API are 1.26), and lists blocks
// that only pass on the 1.27 toolchain.
func langPass(gen, floor string, blocks []*block) {
	root := harnessRoot(gen)
	tmp, err := os.MkdirTemp(gen, "dxcheck-go126-")
	if err != nil {
		fmt.Println("lang go1.26: skipped:", err)
		return
	}
	defer os.RemoveAll(tmp)
	mod, err := os.ReadFile(filepath.Join(root, "go.mod"))
	if err != nil {
		fmt.Println("lang go1.26: skipped:", err)
		return
	}
	var fixed []string
	for _, l := range strings.Split(string(mod), "\n") {
		t := strings.TrimSpace(l)
		switch {
		case strings.HasPrefix(t, "go "):
			l = "go 1.26.0"
		case strings.HasPrefix(t, "toolchain "):
			l = ""
		case strings.Contains(t, "=> ./"):
			before, after, _ := strings.Cut(l, "=> ./")
			l = before + "=> " + filepath.Join(root, after)
		}
		fixed = append(fixed, l)
	}
	sum, _ := os.ReadFile(filepath.Join(root, "go.sum"))
	if err := os.WriteFile(filepath.Join(tmp, "go.mod"), []byte(strings.Join(fixed, "\n")), 0o644); err != nil {
		fmt.Println("lang go1.26: skipped:", err)
		return
	}
	_ = os.WriteFile(filepath.Join(tmp, "go.sum"), sum, 0o644)
	var needs []string
	var mu sync.Mutex
	parallel(blocks, func(b *block) {
		if len(b.Problems) != 0 {
			return
		}
		dir := filepath.Join(tmp, "gen", b.ID)
		if err := b.writeSource(dir, filepath.Base(b.File)); err != nil {
			return
		}
		if out, err := goCmdEnv(tmp, []string{"GOTOOLCHAIN=" + floor}, "vet", "./gen/"+b.ID); err != nil {
			first := firstError(out)
			mu.Lock()
			needs = append(needs, fmt.Sprintf("%s:%d (%s) — %s", b.Page, b.Line, b.Heading, first))
			mu.Unlock()
		}
	})
	slices.Sort(needs)
	fmt.Printf("floor %s (informational): %d passing block(s) need go1.27\n", floor, len(needs))
	for _, n := range needs {
		fmt.Println("    " + n)
	}
}

func firstError(s string) string {
	for _, l := range strings.Split(s, "\n") {
		if strings.Contains(l, ".go:") {
			if _, after, ok := strings.Cut(l, ".go:"); ok {
				return strings.TrimSpace(after)
			}
		}
	}
	return strings.TrimSpace(s)
}

func checkNewcomer(gofmt, dir string) bool {
	ok := true
	out, err := exec.Command(gofmt, "-l", dir).CombinedOutput()
	if err != nil || len(bytes.TrimSpace(out)) != 0 {
		fmt.Printf("FAIL newcomer gofmt:\n%s", out)
		ok = false
	}
	if out, err := goCmd(".", "vet", "./"+filepath.ToSlash(filepath.Clean(dir))+"/..."); err != nil {
		fmt.Printf("FAIL newcomer go vet:\n%s", out)
		ok = false
	}
	if ok {
		fmt.Println("newcomer programs: gofmt and go vet clean")
	}
	return ok
}
