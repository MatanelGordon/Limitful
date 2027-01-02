from pathlib import Path
import shutil
import subprocess
from tempfile import TemporaryDirectory
import unittest

from check import extract


class FenceTests(unittest.TestCase):
    def test_only_immediately_preceding_marker_skips(self) -> None:
        blocks = list(extract("sample.md", """## A
<!-- dx: fragment -->
```rust
invalid
```
<!-- dx: fragment -->

```rust
#[test] fn t() {}
```
````text
```rust
```
````
### B
~~~rust
fn main() {}
~~~
"""))
        self.assertEqual([b.fragment for b in blocks], [True, False, False])
        self.assertEqual(blocks[1].source, "#[test] fn t() {}\n")
        self.assertEqual(blocks[2].label, "sample.md:16 § A / B")

    def test_one_bad_test_does_not_hide_the_next_target(self) -> None:
        with TemporaryDirectory(dir=".") as tmp:
            docs = Path(tmp).resolve()
            harness = docs / "_dx-harness"
            harness.mkdir()
            for script in ("check.sh", "check.py"):
                shutil.copy(script, harness)
            (harness / "Cargo.toml").write_text(
                '[workspace]\n[package]\nname="negative-control"\nversion="0.0.0"\nedition="2024"\n'
            )
            page = docs / "p.md"
            page.write_text("""## Bad test
```rust
#[test] fn fails() { let _: usize = false; let _: bool = 1; }
```
```rust
fn main() {}
```
<!-- dx: fragment -->
```rust
not valid Rust
```
""")
            command = ["sh", str(harness / "check.sh")]  # a .sh is not executable on Windows
            bad = subprocess.run(command, cwd=docs, capture_output=True, text=True)
            self.assertNotEqual(bad.returncode, 0)
            self.assertIn("p.md:2 § Bad test", bad.stderr)
            self.assertIn("E0308", bad.stderr)
            self.assertEqual(bad.stdout.strip(), "checked=2 passed=1 failed=1 skipped=1")
            page.write_text("```rust\nfn main() {}\n```\n")
            good = subprocess.run(command, cwd=docs, capture_output=True, text=True)
            self.assertEqual(good.returncode, 0, good.stderr)
            self.assertEqual(good.stdout.strip(), "checked=1 passed=1 failed=0 skipped=0")

    def test_a_compiling_but_unformatted_block_fails(self) -> None:
        with TemporaryDirectory(dir=".") as tmp:
            docs = Path(tmp).resolve()
            harness = docs / "_dx-harness"
            harness.mkdir()
            for script in ("check.sh", "check.py"):
                shutil.copy(script, harness)
            (harness / "Cargo.toml").write_text(
                '[workspace]\n[package]\nname="format-control"\nversion="0.0.0"\nedition="2024"\n'
            )
            page = docs / "p.md"
            page.write_text("## Messy\n```rust\nfn main() { let x=1; println!(\"{x}\"); }\n```\n")
            command = ["sh", str(harness / "check.sh")]  # a .sh is not executable on Windows
            messy = subprocess.run(command, cwd=docs, capture_output=True, text=True)
            self.assertNotEqual(messy.returncode, 0)
            self.assertIn("p.md:2 § Messy: not rustfmt-clean", messy.stderr)
            self.assertEqual(messy.stdout.strip(), "checked=1 passed=0 failed=1 skipped=0")
            page.write_text('## Tidy\n```rust\nfn main() {\n    let x = 1;\n    println!("{x}");\n}\n```\n')
            tidy = subprocess.run(command, cwd=docs, capture_output=True, text=True)
            self.assertEqual(tidy.returncode, 0, tidy.stderr)
            self.assertEqual(tidy.stdout.strip(), "checked=1 passed=1 failed=0 skipped=0")

    def test_a_rust_fence_the_parser_would_skip_is_an_error(self) -> None:
        # R10-8: none of these opens a block, so each would go unchecked without a word.
        hidden = {
            "rs": "```rs\nfn main() {}\n```\n",
            "capital": "```Rust\nfn main() {}\n```\n",
            "quoted": "> ```rust\n> fn main() {}\n> ```\n",
            "indented": "1. Step\n\n    ```rust\n    fn main() {}\n    ```\n",
            "tab": "- Step\n\n\t~~~rust\n\tfn main() {}\n\t~~~\n",
        }
        for name, text in hidden.items():
            with self.subTest(name), self.assertRaises(ValueError) as refused:
                list(extract("sample.md", "# Title\n\n" + text))
            self.assertRegex(str(refused.exception), r"^sample\.md:\d+: ")
        line = "sample.md:5: "
        with self.assertRaises(ValueError) as refused:
            list(extract("sample.md", "# Title\n\n" + hidden["indented"]))
        self.assertTrue(str(refused.exception).startswith(line), refused.exception)

    def test_other_languages_and_nested_fences_are_left_alone(self) -> None:
        text = """```toml
rs = "1"
```
> ```sh
> cargo add rust
> ```

    ```text
    rust
    ```
````markdown
> ```rust
    ```Rust
```rs
````
```rust,no_run
fn main() {}
```
"""
        self.assertEqual([b.line for b in extract("sample.md", text)], [16])

    def test_real_mode_runs_the_tests_on_the_pages(self) -> None:
        # R10-7: a test on a page that compiles and fails must fail the harness.
        with TemporaryDirectory(dir=".") as tmp:
            docs = Path(tmp).resolve()
            real = docs / "_dx-harness" / "real"
            real.mkdir(parents=True)
            for script in ("check.sh", "check.py"):
                shutil.copy(script, real.parent)
            (real / "Cargo.toml").write_text(
                '[workspace]\n[package]\nname="run-control"\nversion="0.0.0"\nedition="2024"\n'
            )
            page = docs / "p.md"
            passing = "```rust\n#[test]\nfn adds() {\n    assert_eq!(1 + 1, 2);\n}\n```\n"
            failing = "```rust\n#[test]\nfn lies() {\n    assert_eq!(1 + 1, 3);\n}\n```\n"
            program = "```rust\nfn main() {\n    panic!(\"a program is compiled, never run\");\n}\n```\n"
            page.write_text("## Sums\n" + passing + failing + program)
            command = ["sh", str(real.parent / "check.sh"), "--real"]
            bad = subprocess.run(command, cwd=docs, capture_output=True, text=True)
            self.assertNotEqual(bad.returncode, 0)
            self.assertIn("p.md:8 § Sums: a test failed", bad.stderr)
            self.assertNotIn("p.md:2 § Sums", bad.stderr)
            self.assertEqual(
                bad.stdout.splitlines(),
                ["tests: blocks=2 passed=1 failed=1", "checked=3 passed=2 failed=1 skipped=0"],
            )
            page.write_text("## Sums\n" + passing + program)
            good = subprocess.run(command, cwd=docs, capture_output=True, text=True)
            self.assertEqual(good.returncode, 0, good.stderr)
            self.assertEqual(
                good.stdout.splitlines(),
                ["tests: blocks=1 passed=1 failed=0", "checked=2 passed=2 failed=0 skipped=0"],
            )

    def test_a_page_test_that_hangs_is_stopped_and_fails(self) -> None:
        with TemporaryDirectory(dir=".") as tmp:
            docs = Path(tmp).resolve()
            real = docs / "_dx-harness" / "real"
            real.mkdir(parents=True)
            shutil.copy("check.sh", real.parent)
            limit = "TEST_SECONDS = 300"
            source = Path("check.py").read_text(encoding="utf-8")
            self.assertEqual(source.count(limit), 1)
            (real.parent / "check.py").write_text(source.replace(limit, "TEST_SECONDS = 3"), encoding="utf-8")
            (real / "Cargo.toml").write_text(
                '[workspace]\n[package]\nname="hang-control"\nversion="0.0.0"\nedition="2024"\n'
            )
            hangs = "#[test]\nfn hangs() {\n    loop {\n        std::thread::park();\n    }\n}\n"
            (docs / "p.md").write_text("## Waits\n```rust\n" + hangs + "```\n")
            command = ["sh", str(real.parent / "check.sh"), "--real"]
            hung = subprocess.run(command, cwd=docs, capture_output=True, text=True, timeout=120)
            self.assertNotEqual(hung.returncode, 0)
            self.assertIn("did not end within 3 s", hung.stderr)
            self.assertEqual(hung.stdout.splitlines()[-1], "checked=1 passed=1 failed=0 skipped=0")

    def test_skipped_blocks_are_listed(self) -> None:
        with TemporaryDirectory(dir=".") as tmp:
            docs = Path(tmp).resolve()
            harness = docs / "_dx-harness"
            harness.mkdir()
            for script in ("check.sh", "check.py"):
                shutil.copy(script, harness)
            (harness / "Cargo.toml").write_text(
                '[workspace]\n[package]\nname="skip-control"\nversion="0.0.0"\nedition="2024"\n'
            )
            (docs / "p.md").write_text(
                "## Kept\n```rust\nfn main() {}\n```\n## Cut\n<!-- dx: fragment -->\n```rust\nnot Rust\n```\n"
            )
            run = subprocess.run(["sh", str(harness / "check.sh")], cwd=docs, capture_output=True, text=True)
            self.assertEqual(run.returncode, 0, run.stderr)
            self.assertIn("skipped (fragment): p.md:7 § Cut", run.stderr)
            self.assertEqual(run.stdout.strip(), "checked=1 passed=1 failed=0 skipped=1")
