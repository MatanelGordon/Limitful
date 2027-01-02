"""The Prometheus extra as a package: what imports prometheus_client, and what does not."""

import ast
import subprocess
import sys
import textwrap
from pathlib import Path

import limitful
import limitful.prometheus

_PACKAGE = Path(limitful.__file__).parent


def _run_python(source: str) -> str:
    """Run `source` in a new interpreter that sees this package, and return its output."""
    script = f"import sys\nsys.path.insert(0, {str(_PACKAGE.parent)!r})\n"
    script += textwrap.dedent(source)
    done = subprocess.run(
        [sys.executable, "-c", script], capture_output=True, text=True, timeout=60, check=False
    )
    assert done.returncode == 0, done.stderr
    return done.stdout.strip()


def test_importing_limitful_does_not_import_prometheus_client() -> None:
    output = _run_python(
        """
        import limitful, limitful.testing
        print(sorted(n for n in sys.modules if n.split(".")[0] == "prometheus_client"))
        """
    )

    assert output == "[]"


def test_without_the_extra_the_import_says_what_to_install() -> None:
    output = _run_python(
        """
        sys.modules["prometheus_client"] = None
        try:
            import limitful.prometheus
        except ImportError as error:
            print(error)
        """
    )

    assert output == "install limitful[prometheus]"


def test_only_the_prometheus_module_imports_prometheus_client() -> None:
    importers: list[str] = []
    for path in sorted(_PACKAGE.rglob("*.py")):
        for node in ast.walk(ast.parse(path.read_text(encoding="utf-8"))):
            if isinstance(node, ast.Import):
                names = [alias.name for alias in node.names]
            elif isinstance(node, ast.ImportFrom) and node.level == 0:
                names = [node.module or ""]
            else:
                continue
            if any(name.split(".")[0] == "prometheus_client" for name in names):
                importers.append(str(path.relative_to(_PACKAGE)))

    assert set(importers) == {"prometheus.py"}


def test_every_public_name_is_listed_and_documented() -> None:
    assert limitful.prometheus.__all__ == ["LimitfulCollector", "SnapshotSource"]
    for name in limitful.prometheus.__all__:
        assert (getattr(limitful.prometheus, name).__doc__ or "").strip(), name
