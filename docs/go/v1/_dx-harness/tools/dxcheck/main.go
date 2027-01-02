// Command dxcheck extracts every fenced go block from docs/go/v1/*.md,
// writes each to its own package under gen/, and checks it against the library:
//
//  1. gofmt -l on the raw block (no autoformat, no import fixing);
//  2. go vet on the package (type-checks the block and its _test.go form);
//  3. go test on the blocks that are tests, print a documented output, or name
//     a test.
//
// Required settings are positional parameters (decisions.md GO-004), so the
// type check in step 2 is what enforces them.
//
// The comment "<!-- dx: DIRECTIVES -->" directly before a fence says more about
// the block. Commas separate the directives:
//
//   - fragment: not a whole file. It is skipped and counted separately.
//   - helper NAME: defines a helper.
//   - uses NAME: checked with a copy of that helper in its package, so a page
//     can call a helper that another page shows in full.
//   - test NAME: run with testdata/NAME_test.go in its package.
//
// An informational pass vets every block with the go1.26 toolchain (the
// documented floor, language and standard library) and lists the blocks that
// need go1.27. The last line is
// "checked=<n> passed=<n> failed=<n> skipped=<n>".
package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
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
	Test     string // the test file that runs this block
	Shared   string // the source of that helper
	File     string
	Runnable bool
	Pending  string // the test that may still fail, from the -pending file
	Problems []string
}

func main() {
	docs := flag.String("docs", "", "docs/go/v1 directory")
	gen := flag.String("gen", "", "output directory inside the harness module")
	tests := flag.String("tests", "testdata", "directory of the tests that blocks name")
	gofmt := flag.String("gofmt", "gofmt", "gofmt binary from the checking toolchain")
	newcomer := flag.String("newcomer", "", "optional newcomer program tree to vet and gofmt")
	pending := flag.String("pending", "", "optional file with the tests that may still fail")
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
	if err := markPending(*pending, blocks); err != nil {
		fatal(err)
	}
	if err := write(*gen, *tests, blocks); err != nil {
		fatal(err)
	}
	if err := checkFormat(*gofmt, *gen, blocks); err != nil {
		fatal(err)
	}
	if err := vetAll(*gen, blocks); err != nil {
		fatal(err)
	}
	ran, err := runTests(*gen, blocks)
	if err != nil {
		fatal(err)
	}
	fmt.Printf("ran the tests of %d block(s)\n", ran)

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
		if err := floorPass(*gen, *floor, blocks); err != nil {
			fatal(err)
		}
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
	runRE     = regexp.MustCompile(`(?m)^func Test\w*\(|^\t// (Unordered o|O)utput:`)
	nonWord   = regexp.MustCompile(`[^a-z0-9]+`)
	markerRE  = regexp.MustCompile(`^<!-- dx: (.+) -->$`)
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
						ID:      fmt.Sprintf("%s_L%04d", stem, n),
						Page:    name,
						Line:    n,
						Heading: strings.Join(hs, " › "),
					}
					if m := markerRE.FindStringSubmatch(strings.TrimSpace(prev)); m != nil {
						if err := cur.mark(m[1]); err != nil {
							return nil, fmt.Errorf("%s:%d: %w", name, n, err)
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

// mark applies the directives of a marker comment, which commas separate.
func (b *block) mark(directives string) error {
	for directive := range strings.SplitSeq(directives, ", ") {
		kind, name, _ := strings.Cut(directive, " ")
		switch {
		case directive == "fragment":
			b.Fragment = true
		case kind == "helper" && name != "":
			b.Helper = name
		case kind == "uses" && name != "":
			b.Uses = name
		case kind == "test" && name != "":
			b.Test = name
		default:
			return fmt.Errorf("unknown directive %q", directive)
		}
	}
	return nil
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

// markPending marks the blocks that hold a test named in file. Every name must
// exist, so the file cannot outlive the tests it lists.
func markPending(file string, blocks []*block) error {
	if file == "" {
		return nil
	}
	data, err := os.ReadFile(file)
	if err != nil {
		return err
	}
	for line := range strings.Lines(string(data)) {
		name := strings.TrimSpace(line)
		if name == "" || strings.HasPrefix(name, "#") {
			continue
		}
		i := slices.IndexFunc(blocks, func(b *block) bool {
			return !b.Fragment && strings.Contains(b.Source, "\nfunc "+name+"(")
		})
		if i < 0 {
			return fmt.Errorf("%s: no block declares %s", file, name)
		}
		blocks[i].Pending = name
	}
	return nil
}

// reportPending lists the pending blocks whose tests ran, and takes their
// failures out of the result.
func reportPending(blocks []*block, failed map[string]string) {
	for _, b := range blocks {
		if b.Pending == "" || !b.Runnable || len(b.Problems) > 0 {
			continue
		}
		if _, fails := failed[b.ID]; fails {
			fmt.Printf("PENDING %s:%d %s still fails\n", b.Page, b.Line, b.Pending)
			delete(failed, b.ID)
			continue
		}
		fmt.Printf("PENDING %s:%d %s passes now: remove it from the pending file\n", b.Page, b.Line, b.Pending)
	}
}

// writeSource writes the block to dir, with its helper and its test beside it.
func (b *block) writeSource(tests, dir, file string) error {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return err
	}
	if b.Shared != "" {
		if err := os.WriteFile(filepath.Join(dir, "helper.go"), []byte(b.Shared), 0o644); err != nil {
			return err
		}
	}
	if b.Test != "" {
		test, err := os.ReadFile(filepath.Join(tests, b.Test+"_test.go"))
		if err != nil {
			return fmt.Errorf("%s:%d: %w", b.Page, b.Line, err)
		}
		if err := os.WriteFile(filepath.Join(dir, "run_test.go"), test, 0o644); err != nil {
			return err
		}
	}
	return os.WriteFile(filepath.Join(dir, file), []byte(b.Source), 0o644)
}

func write(gen, tests string, blocks []*block) error {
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
		b.Runnable = b.Test != "" || runRE.MatchString(b.Source)
		if err := b.writeSource(tests, dir, file); err != nil {
			return err
		}
	}
	return nil
}

// checkFormat runs gofmt once over all blocks, and again only for the ones that
// it names.
func checkFormat(gofmt, gen string, blocks []*block) error {
	out, err := exec.Command(gofmt, "-l", gen).CombinedOutput()
	found := map[string]string{}
	for line := range strings.Lines(string(out)) {
		id := ""
		if m := packageRE.FindStringSubmatch(line); m != nil {
			id = m[1]
		}
		found[id] += line
	}
	if err != nil && len(found) == 0 {
		found[""] = err.Error()
	}
	for _, b := range blocks {
		if found[b.ID] == "" || b.Fragment {
			continue
		}
		delete(found, b.ID)
		// Empty when the fault is in the copy of a helper, which is a block too.
		if diff, _ := exec.Command(gofmt, "-d", b.File).CombinedOutput(); len(diff) > 0 {
			b.Problems = append(b.Problems, "gofmt -l reports the raw block:\n"+trimDiff(string(diff)))
		}
	}
	return unassigned("gofmt", found)
}

func trimDiff(d string) string {
	lines := strings.Split(d, "\n")
	if len(lines) > 30 {
		lines = append(lines[:30], "...")
	}
	return strings.Join(lines, "\n")
}

func goCmd(dir string, env []string, args ...string) (string, error) {
	cmd := exec.CommandContext(context.Background(), "go", args...)
	cmd.Dir = dir
	cmd.Env = append(os.Environ(), env...)
	out, err := cmd.CombinedOutput()
	return string(out), err
}

func harnessRoot(gen string) string { return filepath.Dir(gen) }

// packagesOf is the pattern for every generated package. One go command for
// all of them is many times faster than one command each.
func packagesOf(gen string) string { return "./" + filepath.Base(gen) + "/..." }

var packageRE = regexp.MustCompile(`gen(?:-selftest)?[/\\](\w+)`)

// vet runs go vet over all blocks and returns its complaints by block ID.
// Complaints about no block, such as a broken go.mod, come under "".
func vet(gen string, env []string, flags ...string) map[string]string {
	out, err := goCmd(harnessRoot(gen), env, slices.Concat([]string{"vet"}, flags, []string{packagesOf(gen)})...)
	if err == nil {
		return nil
	}
	found := map[string]string{}
	id := ""
	for line := range strings.Lines(out) {
		if m := packageRE.FindStringSubmatch(line); m != nil {
			id = m[1]
		}
		// go reports the modules and toolchains it downloads on the same stream.
		if !strings.HasPrefix(line, "#") && !strings.HasPrefix(line, "go: downloading ") {
			found[id] += line
		}
	}
	if len(found) == 0 {
		found[""] = err.Error()
	}
	return found
}

func vetAll(gen string, blocks []*block) error {
	found := vet(gen, nil)
	for _, b := range blocks {
		if problem := found[b.ID]; problem != "" && !b.Fragment {
			b.Problems = append(b.Problems, "go vet:\n"+problem)
			delete(found, b.ID)
		}
	}
	return unassigned("go vet", found)
}

func unassigned(command string, found map[string]string) error {
	for id, problem := range found {
		return fmt.Errorf("%s failed outside every block (%q):\n%s", command, id, problem)
	}
	return nil
}

// runTests runs the tests and examples of every block that has some, unless
// the block already failed.
func runTests(gen string, blocks []*block) (ran int, err error) {
	args := []string{"test", "-json", "-count=1", "-vet=off", "-timeout=60s"}
	byID := map[string]*block{}
	for _, b := range blocks {
		if b.Runnable && len(b.Problems) == 0 {
			byID[b.ID] = b
			args = append(args, "./"+filepath.Base(gen)+"/"+b.ID)
		}
	}
	if len(byID) == 0 {
		return 0, nil
	}
	out, err := goCmd(harnessRoot(gen), nil, args...)
	if err == nil {
		reportPending(blocks, nil)
		return len(byID), nil
	}
	found, output := map[string]string{}, map[string]string{}
	for line := range strings.Lines(out) {
		var e struct{ Action, Package, ImportPath, Output string }
		if json.Unmarshal([]byte(line), &e) != nil {
			found[""] += line
			continue
		}
		id := ""
		if m := packageRE.FindStringSubmatch(e.Package + e.ImportPath); m != nil {
			id = m[1]
		}
		output[id] += e.Output
		if e.Action == "fail" || e.Action == "build-fail" {
			found[id] = output[id]
		}
	}
	reportPending(blocks, found)
	for id, b := range byID {
		if problem, failed := found[id]; failed {
			b.Problems = append(b.Problems, "go test:\n"+problem)
			delete(found, id)
		}
	}
	return len(byID), unassigned("go test", found)
}

// floorPass vets the blocks with the toolchain and the language version that
// the library supports at least, and lists the ones that need a newer one.
func floorPass(gen, floor string, blocks []*block) error {
	root := harnessRoot(gen)
	mod, err := os.ReadFile(filepath.Join(root, "go.mod"))
	if err != nil {
		return err
	}
	sum, err := os.ReadFile(filepath.Join(root, "go.sum"))
	if err != nil {
		return err
	}
	goLine := regexp.MustCompile(`(?m)^go .*$`)
	floorMod := filepath.Join(gen, "floor.mod")
	if err := os.WriteFile(floorMod, goLine.ReplaceAll(mod, []byte("go 1.26.0")), 0o644); err != nil {
		return err
	}
	if err := os.WriteFile(filepath.Join(gen, "floor.sum"), sum, 0o644); err != nil {
		return err
	}
	found := vet(gen, []string{"GOTOOLCHAIN=" + floor}, "-modfile="+floorMod)
	var needs []string
	for _, b := range blocks {
		if problem := found[b.ID]; problem != "" {
			if len(b.Problems) == 0 {
				needs = append(needs, fmt.Sprintf("%s:%d (%s): %s", b.Page, b.Line, b.Heading, firstError(problem)))
			}
			delete(found, b.ID)
		}
	}
	fmt.Printf("floor %s (informational): %d passing block(s) need go1.27\n", floor, len(needs))
	for _, n := range needs {
		fmt.Println("    " + n)
	}
	return unassigned("go vet with "+floor, found)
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
	if out, err := goCmd(".", nil, "vet", "./"+filepath.ToSlash(filepath.Clean(dir))+"/..."); err != nil {
		fmt.Printf("FAIL newcomer go vet:\n%s", out)
		ok = false
	}
	if ok {
		fmt.Println("newcomer programs: gofmt and go vet clean")
	}
	return ok
}
