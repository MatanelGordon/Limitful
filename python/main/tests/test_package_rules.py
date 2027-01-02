"""Rules the whole package keeps, checked by reading its source."""

import ast
from pathlib import Path

import limitful

_PACKAGE = Path(limitful.__file__).parent

# The application decides what a process signal means (drain, cancel-pending or nothing).
# The library must never listen for one, or hook interpreter exit, on anyone's behalf.
_FORBIDDEN = frozenset({"signal", "atexit"})


def _imported_modules(source: str) -> set[str]:
    found: set[str] = set()
    for node in ast.walk(ast.parse(source)):
        if isinstance(node, ast.Import):
            found.update(alias.name.split(".")[0] for alias in node.names)
        elif isinstance(node, ast.ImportFrom) and node.module is not None and node.level == 0:
            found.add(node.module.split(".")[0])
    return found


def test_the_import_scan_sees_every_import_form() -> None:
    source = "import signal\nimport os.path\nfrom atexit import register\nfrom . import x\n"

    assert _imported_modules(source) == {"signal", "os", "atexit"}


def test_the_package_never_listens_for_process_signals_or_exit() -> None:
    files = sorted(_PACKAGE.rglob("*.py"))
    assert files, "the package source was not found"

    offenders = {
        str(path.relative_to(_PACKAGE)): sorted(
            _imported_modules(path.read_text(encoding="utf-8")) & _FORBIDDEN
        )
        for path in files
    }

    assert {name: found for name, found in offenders.items() if found} == {}


def test_the_package_never_calls_add_signal_handler() -> None:
    offenders = [
        str(path.relative_to(_PACKAGE))
        for path in sorted(_PACKAGE.rglob("*.py"))
        if "add_signal_handler" in path.read_text(encoding="utf-8")
    ]

    assert offenders == []
