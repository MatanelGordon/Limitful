"""One heavy command at a time on this machine. Usage and rules: scripts/README.md.

    python scripts/heavy_lock run -- COMMAND [ARG...]
    python scripts/heavy_lock shell "COMMAND LINE"      (or LIMITFUL_CMD)
    python scripts/heavy_lock status | reap | install-reaper | uninstall-reaper
"""

from __future__ import annotations

import os
import secrets
import signal
import socket
import subprocess
import sys
import time
from typing import List, Optional

sys.dont_write_bytecode = True  # no __pycache__ left in the repository

import lockfile  # noqa: E402
import process  # noqa: E402
import schedule  # noqa: E402

SWITCH = "LIMITFUL_LOCK"  # "off" in pipelines; agents never set it (CLAUDE.md)
HELD = "LIMITFUL_LOCK_HELD"  # tells a nested run that its parent holds the lock
EXIT_USAGE = 2
EXIT_LOST = 75
EXIT_CANNOT_RUN = 126
EXIT_NOT_FOUND = 127


def say(message: str) -> None:
    print(f"[heavy-lock] {message}", file=sys.stderr, flush=True)


def current_branch() -> str:
    for query in (["symbolic-ref", "--short", "-q", "HEAD"], ["rev-parse", "--short", "HEAD"]):
        try:
            found = subprocess.run(
                ["git"] + query, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL,
                universal_newlines=True,
            )
        except OSError:
            break
        if found.returncode == 0:
            name = found.stdout.strip()
            return name if query[0] == "symbolic-ref" else f"detached@{name}"
    return f"no-git:{os.path.basename(os.getcwd())}"


class Interrupt:
    """Records the first interrupting signal; the main loop acts on it."""

    def __init__(self) -> None:
        self.number: Optional[int] = None
        for name in ("SIGINT", "SIGTERM", "SIGHUP", "SIGQUIT", "SIGBREAK"):
            number = getattr(signal, name, None)
            if number is None:
                continue
            if name == "SIGHUP" and signal.getsignal(number) == signal.SIG_IGN:
                continue  # started under nohup
            signal.signal(number, self._record)

    def _record(self, number, frame) -> None:
        if self.number is None:
            self.number = number

    def __call__(self) -> bool:
        return self.number is not None


def unlocked(argv: process.Command) -> int:
    """Runs the command as if this tool were not there."""
    command = process.resolve(argv)
    if os.name == "nt":
        signal.signal(signal.SIGINT, signal.SIG_IGN)  # the command answers Ctrl+C
        return subprocess.call(command)
    signal.signal(signal.SIGPIPE, signal.SIG_DFL)
    sys.stdout.flush()
    os.execvp(command[0], command)
    raise AssertionError("execvp returned")


def locked(argv: process.Command) -> int:
    lock = lockfile.Lock(lockfile.lock_directory(), lockfile.timing_from_environment())
    if inside_the_holder(lock):
        return unlocked(argv)

    jobs = process.job_limit(os.environ)
    token = secrets.token_hex(16)
    text = argv if isinstance(argv, str) else " ".join(argv)
    command = " ".join(text.split())[:200]
    details = {
        "token": token,
        "pid": str(os.getpid()),
        "host": socket.gethostname(),
        "since": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        "command": command,
    }
    interrupt = Interrupt()
    try:
        if not lockfile.acquire(lock, current_branch(), details, say, interrupt):
            return 128 + interrupt.number
        environment = process.capped_environment(os.environ, jobs)
        environment[HELD] = token
        tree = process.start(argv, environment, jobs)
        try:
            return supervise(tree, lock, token, interrupt)
        finally:
            tree.close()
    finally:
        lock.release(token)


def inside_the_holder(lock: lockfile.Lock) -> bool:
    """Whether the lock is already held for this run, by a parent: waiting would never end."""
    holder = lock.holder()
    if not holder or holder.age >= lock.timing.stale:
        return False
    if holder.token and holder.token == os.environ.get(HELD):
        return True
    # Some tools drop the environment on the way down, so ask the process tree too.
    pid = holder.details.get("pid", "")
    return (
        holder.details.get("host") == socket.gethostname()
        and pid.isdigit()
        and int(pid) in process.ancestors()
    )


def supervise(tree: process.Tree, lock: lockfile.Lock, token: str, interrupt: Interrupt) -> int:
    """Waits for the command, sending a heartbeat; stops it on interrupt or lost ownership."""
    heartbeat, stale = lock.timing.heartbeat, lock.timing.stale
    last_beat = time.monotonic()
    next_beat = last_beat + heartbeat
    try:
        while True:
            code = tree.poll()
            if interrupt():
                say("interrupted: stopping the command")
                tree.stop()
                return 128 + interrupt.number
            if code is not None:
                break
            now = time.monotonic()
            if now >= next_beat:
                try:
                    owned = lock.beat(token)
                except OSError as error:
                    # Try again shortly, but give up before others may call the lock stale.
                    owned = now - last_beat < stale - heartbeat
                    say(f"heartbeat failed: {error}")
                else:
                    last_beat, next_beat = now, now + heartbeat
                if not owned:
                    say("lost ownership of the lock: stopping the command")
                    tree.stop()
                    return EXIT_LOST
            tree.collect_orphans()
            time.sleep(min(0.1, heartbeat / 4))
        if tree.leftovers():
            say("the command ended but left processes running: stopping them")
            tree.stop()
        if interrupt():  # it arrived as the command was ending
            return 128 + interrupt.number
        # The lock may have gone since the last heartbeat, while the machine slept, say.
        try:
            if not lock.beat(token):
                say("lost ownership of the lock before the command ended")
                return EXIT_LOST
        except OSError as error:
            say(f"could not check the lock: {error}")
        return code if code >= 0 else 128 - code
    except BaseException:
        tree.stop()
        raise


def status(lock: lockfile.Lock) -> int:
    holder = lock.holder()
    if not holder:
        print(f"free ({lock.path})")
        return 0
    stale = " [stale]" if holder.age >= lock.timing.stale else ""
    print(f"held by {holder.describe()}{stale} ({lock.path})")
    return 0


def main(arguments: List[str]) -> int:
    if not arguments:
        say(__doc__)
        return EXIT_USAGE
    action, rest = arguments[0], arguments[1:]
    switch = os.environ.get(SWITCH, "").lower()
    if switch not in ("", "on", "off"):
        say(f"{SWITCH} must be 'on' or 'off', not '{os.environ[SWITCH]}'")
        return EXIT_USAGE

    if action in ("run", "shell"):
        if action == "run":
            argv = rest[1:] if rest[:1] == ["--"] else rest
        else:
            text = " ".join(rest) or os.environ.get("LIMITFUL_CMD", "")
            argv = process.shell_command(text) if text.strip() else []
        if not argv:
            say('no command: use run -- COMMAND, or make locked CMD="..."')
            return EXIT_USAGE
        try:
            return unlocked(argv) if switch == "off" else locked(argv)
        except FileNotFoundError as error:
            say(f"command not found: {error.filename or argv[0]}")
            return EXIT_NOT_FOUND
        except PermissionError as error:
            say(f"cannot run: {error}")
            return EXIT_CANNOT_RUN

    lock = lockfile.Lock(lockfile.lock_directory(), lockfile.timing_from_environment())
    if action == "status":
        return status(lock)
    if action == "reap":
        lockfile.reap_and_report(lock)
        return 0
    if action == "install-reaper":
        say(schedule.install(lock.directory))
        return 0
    if action == "uninstall-reaper":
        say(schedule.uninstall(lock.directory))
        return 0
    say(__doc__)
    return EXIT_USAGE


if __name__ == "__main__":
    try:
        sys.exit(main(sys.argv[1:]))
    except (RuntimeError, ValueError, OSError, subprocess.CalledProcessError) as error:
        say(str(error))
        sys.exit(1)
