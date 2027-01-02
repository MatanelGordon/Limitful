"""Installs and removes the scheduled reaper: cron, or Task Scheduler on Windows.

The schedule runs a copy of lockfile.py kept beside the lock, so that it still works after
the worktree it was installed from is gone. Install again to update the copy.
"""

from __future__ import annotations

import getpass
import os
import shlex
import shutil
import subprocess
import sys
from pathlib import Path
from typing import List

import lockfile

MARKER = "# limitful-lock-reaper"
SCRIPT_NAME = "reaper.py"


def task_name() -> str:
    return f"LimitfulLockReaper-{getpass.getuser()}"


def _base_python() -> str:
    """Not a virtual environment's interpreter, which may live inside a worktree."""
    return getattr(sys, "_base_executable", None) or sys.executable


def _copy_reaper(directory: Path) -> Path:
    directory.mkdir(mode=0o700, parents=True, exist_ok=True)
    target = directory / SCRIPT_NAME
    shutil.copyfile(lockfile.__file__, target)
    return target


def cron_line(python: str, script: Path, environment: "dict[str, str]") -> str:
    # A test's settings travel with its schedule; a real installation has none.
    settings = [
        f"{name}={shlex.quote(value)}"
        for name, value in sorted(environment.items())
        if name.startswith(lockfile.PREFIX)
    ]
    command = settings + [shlex.quote(python), shlex.quote(str(script)), "reap"]
    # cron treats an unescaped % as the end of the command.
    return "* * * * * " + " ".join(command).replace("%", "\\%") + f" >/dev/null 2>&1 {MARKER}"


def schtasks_create(python: str, script: Path) -> List[str]:
    action = f'"{python}" "{script}" reap'
    return ["schtasks", "/Create", "/F", "/SC", "MINUTE", "/MO", "1",
            "/TN", task_name(), "/TR", action]


def _read_crontab() -> List[str]:
    listing = subprocess.run(
        ["crontab", "-l"], stdout=subprocess.PIPE, stderr=subprocess.PIPE, universal_newlines=True
    )
    if listing.returncode == 0:
        return listing.stdout.splitlines()
    if "no crontab" in listing.stderr.lower():
        return []
    # Anything else must not be mistaken for an empty crontab and overwritten.
    raise RuntimeError(f"crontab -l failed: {listing.stderr.strip()}")


def _write_crontab(lines: List[str]) -> None:
    if lines:
        subprocess.run(
            ["crontab", "-"], input="\n".join(lines) + "\n", universal_newlines=True, check=True
        )
    else:
        subprocess.run(["crontab", "-r"], check=True)


def install(directory: Path) -> str:
    if os.name == "nt":
        script = _copy_reaper(directory)
        python = Path(_base_python())
        windowless = python.with_name("pythonw.exe")  # no console window every minute
        chosen = windowless if windowless.exists() else python
        subprocess.run(schtasks_create(str(chosen), script), check=True)
        return f"installed the scheduled task {task_name()} (every minute)"
    if not shutil.which("crontab"):
        raise RuntimeError("crontab was not found; install cron first")
    others = [line for line in _read_crontab() if not line.endswith(MARKER)]
    script = _copy_reaper(directory)
    _write_crontab(others + [cron_line(_base_python(), script, dict(os.environ))])
    return "installed a crontab entry (every minute); the cron service must be running"


def uninstall(directory: Path) -> str:
    if os.name == "nt":
        query = subprocess.run(
            ["schtasks", "/Query", "/TN", task_name()],
            stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
        )
        if query.returncode:
            return "the reaper is not installed"
        subprocess.run(["schtasks", "/Delete", "/F", "/TN", task_name()], check=True)
    else:
        if not shutil.which("crontab"):
            return "the reaper is not installed (there is no crontab)"
        lines = _read_crontab()
        others = [line for line in lines if not line.endswith(MARKER)]
        if others == lines:
            return "the reaper is not installed"
        _write_crontab(others)
    script = directory / SCRIPT_NAME
    if script.exists():
        script.unlink()
    return "removed the reaper schedule"
