"""The machine-wide lock file: who holds it, and whether that holder is still alive.

The first line of the file is the owner's branch name; an empty or absent file is a free
lock. The holder proves it is alive by updating the modified time. Every read-then-write
happens while an operating-system lock on a second file is held, so it is one step. The
kernel drops that lock when a process dies, so it cannot itself go stale.

`python lockfile.py reap` is the scheduled reaper. This file imports nothing beside the
standard library, so a copy of it is all a schedule needs.
"""

from __future__ import annotations

import contextlib
import os
import random
import sys
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Callable, Dict, Iterator, Optional

LOCK_NAME = "heavy.lock"
GUARD_NAME = "heavy.lock.guard"
PREFIX = "LIMITFUL_LOCK_TEST_"  # settings that exist for the lock's own tests


@dataclass(frozen=True)
class Timing:
    """Seconds. The defaults are the contract; only the tests shorten them."""

    heartbeat: float = 30.0
    stale: float = 120.0
    retry_min: float = 10.0
    retry_max: float = 20.0

    def retry_delay(self, uniform: Callable[[float, float], float] = random.uniform) -> float:
        return uniform(self.retry_min, self.retry_max)


def timing_from_environment() -> Timing:
    values = {}
    for name in ("heartbeat", "stale", "retry_min", "retry_max"):
        raw = os.environ.get(PREFIX + name.upper())
        if raw:
            values[name] = float(raw)
    return Timing(**values)


def user_home() -> Path:
    """The account's home, whatever $HOME says: every session must find the same lock."""
    if os.name == "posix":
        import pwd

        with contextlib.suppress(KeyError):
            return Path(pwd.getpwuid(os.getuid()).pw_dir)
    return Path(os.path.expanduser("~"))


def lock_directory() -> Path:
    override = os.environ.get(PREFIX + "DIR")
    return Path(override) if override else user_home() / ".tmp" / "limitful"


@dataclass(frozen=True)
class Holder:
    branch: str
    details: Dict[str, str]
    age: float  # seconds since the last heartbeat

    @property
    def token(self) -> str:
        return self.details.get("token", "")

    def describe(self) -> str:
        pid = self.details.get("pid", "?")
        command = self.details.get("command", "?")
        return (
            f"branch '{self.branch}' (pid {pid}, last heartbeat {max(self.age, 0):.0f}s ago) "
            f"running: {command}"
        )


class GuardBusy(OSError):
    """Another process kept the guard file locked for too long."""


def _try_os_lock(handle) -> bool:
    try:
        if os.name == "nt":
            import msvcrt

            handle.seek(0)
            msvcrt.locking(handle.fileno(), msvcrt.LK_NBLCK, 1)
        else:
            import fcntl

            fcntl.flock(handle.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
    except OSError:
        return False
    return True


def _os_unlock(handle) -> None:
    if os.name == "nt":
        import msvcrt

        handle.seek(0)
        msvcrt.locking(handle.fileno(), msvcrt.LK_UNLCK, 1)
    else:
        import fcntl

        fcntl.flock(handle.fileno(), fcntl.LOCK_UN)


class Lock:
    def __init__(self, directory: Path, timing: Timing) -> None:
        self.directory = directory
        self.path = directory / LOCK_NAME
        self.timing = timing

    @contextlib.contextmanager
    def _guarded(self, patience: float = 5.0) -> Iterator[None]:
        self.directory.mkdir(mode=0o700, parents=True, exist_ok=True)
        with open(self.directory / GUARD_NAME, "a+b") as handle:
            deadline = time.monotonic() + patience
            while not _try_os_lock(handle):
                if time.monotonic() >= deadline:
                    raise GuardBusy(f"{self.directory / GUARD_NAME} stayed locked")
                time.sleep(0.01)
            try:
                yield
            finally:
                _os_unlock(handle)

    def _read(self) -> Optional[Holder]:
        try:
            with open(self.path, encoding="utf-8", errors="replace") as handle:
                text = handle.read()
                modified = os.fstat(handle.fileno()).st_mtime
        except FileNotFoundError:
            return None
        if not text.strip():
            return None
        branch, *rest = text.splitlines()
        details = dict(line.split("=", 1) for line in rest if "=" in line)
        return Holder(branch, details, time.time() - modified)

    def _write(self, text: str) -> None:
        with open(self.path, "w", encoding="utf-8", newline="\n") as handle:
            handle.write(text)

    def holder(self) -> Optional[Holder]:
        with self._guarded():
            return self._read()

    def try_acquire(self, branch: str, details: Dict[str, str]) -> "tuple[bool, Optional[Holder]]":
        """Returns (taken, previous): the live holder in the way, or the stale one replaced."""
        with self._guarded():
            previous = self._read()
            if previous and previous.age < self.timing.stale:
                return False, previous
            lines = [branch] + [f"{key}={value}" for key, value in details.items()]
            self._write("\n".join(lines) + "\n")
            return True, previous

    def beat(self, token: str) -> bool:
        """False when the file no longer names this holder."""
        with self._guarded():
            current = self._read()
            if not current or current.token != token:
                return False
            os.utime(self.path)
            return True

    def release(self, token: str) -> None:
        with self._guarded():
            current = self._read()
            if current and current.token == token:
                self._write("")

    def reap(self) -> Optional[Holder]:
        """Frees a lock that is occupied and has had no heartbeat for the stale period."""
        with self._guarded():
            current = self._read()
            if not current or current.age < self.timing.stale:
                return None
            self._write("")
            return current


def acquire(
    lock: Lock,
    branch: str,
    details: Dict[str, str],
    say: Callable[[str], None],
    interrupted: Callable[[], bool],
    sleep: Callable[[float], None] = time.sleep,
    uniform: Callable[[float, float], float] = random.uniform,
) -> bool:
    """Waits as long as it takes. Returns False only when interrupted while waiting."""
    while not interrupted():
        delay = lock.timing.retry_delay(uniform)
        try:
            taken, previous = lock.try_acquire(branch, details)
        except (GuardBusy, PermissionError) as error:
            # Windows refuses access while another program has the file open; elsewhere it is real.
            if isinstance(error, PermissionError) and os.name != "nt":
                raise
            say(f"the lock file is busy ({error}); trying again in {delay:.0f}s")
        else:
            if taken:
                if previous:
                    say(f"took over a stale lock from {previous.describe()}")
                return True
            say(f"waiting: held by {previous.describe()}; trying again in {delay:.0f}s")
        _sleep_unless(interrupted, delay, sleep)
    return False


def _sleep_unless(
    interrupted: Callable[[], bool], seconds: float, sleep: Callable[[float], None]
) -> None:
    while seconds > 0 and not interrupted():
        step = min(seconds, 0.2)
        sleep(step)
        seconds -= step


def reap_and_report(lock: Lock) -> None:
    freed = lock.reap()
    if freed:
        print(f"[heavy-lock] freed a stale lock held by {freed.describe()}", file=sys.stderr)


if __name__ == "__main__":
    if sys.argv[1:] != ["reap"]:
        sys.exit("usage: lockfile.py reap")
    reap_and_report(Lock(lock_directory(), timing_from_environment()))
