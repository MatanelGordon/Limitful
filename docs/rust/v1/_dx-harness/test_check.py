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
