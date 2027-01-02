"""Tests for the heavy-command lock. Run with `make test-lock`.

They drive the real command line, in separate processes, against a throwaway lock
directory with short intervals. Nothing here touches the machine's own lock or schedule.
"""

from __future__ import annotations

import json
import os
import random
import re
import shutil
import signal
import subprocess
import sys
import tempfile
import time
import unittest
from pathlib import Path
from unittest import mock

ROOT = Path(__file__).resolve().parents[2]
TOOL = ROOT / "scripts" / "heavy_lock"
sys.path.insert(0, str(TOOL))
sys.dont_write_bytecode = True

import lockfile  # noqa: E402
import process  # noqa: E402
import schedule  # noqa: E402

POSIX = os.name == "posix"
PATIENCE = 30.0

# What an outer heavy-lock run, make, or the machine may have set.
INHERITED = re.compile(
    r"^(LIMITFUL_\w+|GOMAXPROCS|GOFLAGS|CARGO_BUILD_JOBS|RUST_TEST_THREADS|VITEST_MAX_WORKERS"
    r"|TURBO_CONCURRENCY|PYTEST_XDIST_AUTO_NUM_WORKERS|UV_CONCURRENT_BUILDS|RAYON_NUM_THREADS"
    r"|DOTNET_PROCESSOR_COUNT|MSBUILDDISABLENODEREUSE|DOTNET_CLI_USE_MSBUILD_SERVER"
    r"|UseSharedCompilation|MAKEFLAGS|MFLAGS|MAKELEVEL|CMD)$",
    re.IGNORECASE,
)

# Appends to a file for as long as it lives, and ignores polite requests to stop.
BEAT = """
import signal, sys, time
for name in ("SIGINT", "SIGTERM", "SIGBREAK"):
    if hasattr(signal, name):
        signal.signal(getattr(signal, name), signal.SIG_IGN)
end = time.time() + 60
while time.time() < end:
    with open(sys.argv[1], "a") as out:
        out.write(".")
    time.sleep(0.02)
"""

# Starts a detached BEAT grandchild, then waits for a gate file.
SPAWN = """
import os, subprocess, sys, time
options = {"start_new_session": True} if os.name == "posix" else {}
child = subprocess.Popen([sys.executable, "-c", sys.argv[1], sys.argv[2]], **options)
with open(sys.argv[2] + ".pid", "w") as out:
    out.write(str(child.pid))
end = time.time() + 60
gate = sys.argv[3]  # also leave if the test's directory is gone
while time.time() < end and not os.path.exists(gate) and os.path.isdir(os.path.dirname(gate)):
    time.sleep(0.02)
"""

HOLD = """
import os, sys, time
open(sys.argv[1], "w").close()
end = time.time() + 60
gate = sys.argv[2]
while time.time() < end and not os.path.exists(gate) and os.path.isdir(os.path.dirname(gate)):
    time.sleep(0.02)
"""


def wait_until(condition, what: str) -> None:
    deadline = time.monotonic() + PATIENCE
    while not condition():
        if time.monotonic() > deadline:
            raise AssertionError(f"timed out waiting until {what}")
        time.sleep(0.02)


def size(path: Path) -> int:
    return path.stat().st_size if path.exists() else 0


class Run:
    def __init__(self, case: "LockCase", arguments, settings, **options) -> None:
        number = len(case.runs)
        self.out_path = case.temp / f"run{number}.out"
        self.err_path = case.temp / f"run{number}.err"
        with open(self.out_path, "wb") as out, open(self.err_path, "wb") as err:
            self.process = subprocess.Popen(
                [sys.executable, str(TOOL)] + arguments,
                cwd=str(case.repo), env=case.environment(**settings),
                stdout=out, stderr=err, **options,
            )
        case.runs.append(self)

    @property
    def out(self) -> str:
        return self.out_path.read_text(errors="replace")

    @property
    def err(self) -> str:
        return self.err_path.read_text(errors="replace")

    def code(self) -> int:
        return self.process.wait(timeout=PATIENCE)


class LockCase(unittest.TestCase):
    def setUp(self) -> None:
        self.temp = Path(tempfile.mkdtemp(prefix="heavy-lock-test-"))
        self.addCleanup(shutil.rmtree, str(self.temp), ignore_errors=True)
        self.directory = self.temp / "lock"
        self.lock_path = self.directory / "heavy.lock"
        self.repo = self.temp / "repo"
        self.repo.mkdir()
        for command in (["init", "-q"], ["symbolic-ref", "HEAD", "refs/heads/feature/x"]):
            subprocess.run(["git"] + command, cwd=str(self.repo), check=True)
        self.runs = []
        self.addCleanup(self._stop_runs)
        self.gate = self.temp / "gate"

    def _stop_runs(self) -> None:
        self.gate.touch()  # lets every waiting command finish
        for run in self.runs:
            if run.process.poll() is None:
                if POSIX:
                    run.process.send_signal(signal.SIGCONT)
                run.process.terminate()
                run.process.wait(timeout=PATIENCE)

    def environment(self, **settings):
        environment = {k: v for k, v in os.environ.items() if not INHERITED.match(k)}
        environment.update(
            LIMITFUL_LOCK_TEST_DIR=str(self.directory),
            LIMITFUL_LOCK_TEST_HEARTBEAT="0.1",
            LIMITFUL_LOCK_TEST_STALE="60",
            LIMITFUL_LOCK_TEST_RETRY_MIN="0.05",
            LIMITFUL_LOCK_TEST_RETRY_MAX="0.1",
            PYTHONDONTWRITEBYTECODE="1",
        )
        environment.update(settings)
        return environment

    def start(self, *command, **settings) -> Run:
        return Run(self, ["run", "--"] + list(command), settings)

    def python(self, code: str, *arguments, **settings) -> Run:
        return self.start(sys.executable, "-c", code, *map(str, arguments), **settings)

    def tool(self, action: str, **settings) -> Run:
        run = Run(self, [action], settings)
        run.code()
        return run

    def hold(self, name: str = "held", **settings) -> Run:
        """A run that has the lock and keeps it until self.gate exists."""
        marker = self.temp / name
        run = self.python(HOLD, marker, self.gate, **settings)
        wait_until(marker.exists, f"{name} has the lock")
        return run

    def someone_else(self, age: float = 0, branch: str = "other/branch") -> None:
        self.directory.mkdir(exist_ok=True)
        self.lock_path.write_text(f"{branch}\ntoken=theirs\npid=1\ncommand=their build\n")
        then = time.time() - age
        os.utime(str(self.lock_path), (then, then))

    def content(self) -> str:
        return self.lock_path.read_text() if self.lock_path.exists() else ""

    def assert_stops_growing(self, path: Path) -> None:
        time.sleep(0.2)
        before = size(path)
        time.sleep(0.4)
        self.assertEqual(before, size(path), "a process of the command is still running")


class Contention(LockCase):
    def test_contending_sessions_run_one_at_a_time(self):
        log = self.temp / "log"
        code = (
            "import sys, time\n"
            "def note(word):\n"
            "    with open(sys.argv[1], 'a') as out: out.write(word + '\\n')\n"
            "note('enter'); time.sleep(0.2); note('leave')\n"
        )
        runs = [self.python(code, log) for _ in range(4)]
        self.assertEqual([0] * 4, [run.code() for run in runs])
        self.assertEqual(["enter", "leave"] * 4, log.read_text().split())
        self.assertEqual("", self.content())

    def test_two_sessions_on_the_same_branch_do_not_both_hold_it(self):
        first = self.hold("first")
        self.assertEqual("feature/x", self.content().splitlines()[0])
        marker = self.temp / "second"
        second = self.python(HOLD, marker, self.temp / "first")
        wait_until(lambda: "waiting: held by branch 'feature/x'" in second.err, "second waits")
        self.assertFalse(marker.exists())
        self.gate.touch()
        self.assertEqual(0, first.code())
        self.assertEqual(0, second.code())
        self.assertTrue(marker.exists())

    def test_a_busy_lock_is_retried_in_the_same_run_and_never_given_up(self):
        self.someone_else()
        run = self.python("print('ran')")
        wait_until(lambda: run.err.count("waiting: held by") >= 5, "several retries")
        self.assertIsNone(run.process.poll())
        self.assertIn("branch 'other/branch' (pid 1", run.err)
        self.assertIn("running: their build", run.err)
        self.lock_path.write_text("")
        self.assertEqual(0, run.code())
        self.assertEqual("ran", run.out.strip())

    def test_a_waiting_session_sleeps_a_new_random_10_to_20_seconds_each_time(self):
        timing = lockfile.Timing()
        self.assertEqual((30, 120, 10, 20), (
            timing.heartbeat, timing.stale, timing.retry_min, timing.retry_max))
        self.someone_else()
        lock = lockfile.Lock(self.directory, timing)
        delays, slept = [], []

        def uniform(low, high):
            delays.append(random.uniform(low, high))
            if len(delays) == 40:  # minutes of waiting later, the holder finishes
                self.lock_path.write_text("")
            return delays[-1]

        taken = lockfile.acquire(
            lock, "mine", {"token": "t"}, say=lambda message: None,
            interrupted=lambda: False, sleep=slept.append, uniform=uniform,
        )
        self.assertTrue(taken)
        self.assertEqual(40, len(delays))
        self.assertTrue(all(10 <= delay <= 20 for delay in delays))
        self.assertGreater(len(set(delays)), 1)
        self.assertAlmostEqual(sum(delays[:-1]), sum(slept), places=3)


class Release(LockCase):
    def test_a_failed_command_releases_the_lock_and_is_not_run_again(self):
        log = self.temp / "log"
        run = self.python("import sys; open(sys.argv[1], 'a').write('x'); sys.exit(3)", log)
        self.assertEqual(3, run.code())
        self.assertEqual("x", log.read_text())
        self.assertEqual("", self.content())

    def test_a_command_that_does_not_exist_releases_the_lock(self):
        run = self.start("no-such-command-here")
        self.assertEqual(127, run.code())
        self.assertEqual("", self.content())

    def interrupt(self, number: int) -> None:
        beats = self.temp / "beats"
        options = {} if POSIX else {"creationflags": subprocess.CREATE_NEW_PROCESS_GROUP}
        run = Run(
            self, ["run", "--", sys.executable, "-c", SPAWN, BEAT, str(beats), str(self.gate)],
            {}, **options,
        )
        wait_until(lambda: size(beats) > 0, "the grandchild runs")
        run.process.send_signal(number if POSIX else signal.CTRL_BREAK_EVENT)
        self.assertEqual(128 + (number if POSIX else signal.SIGBREAK), run.code(), run.err)
        self.assert_stops_growing(beats)
        self.assertEqual("", self.content())

    def test_ctrl_c_stops_the_whole_tree_and_releases(self):
        self.interrupt(signal.SIGINT)

    @unittest.skipUnless(POSIX, "Windows delivers no SIGTERM")
    def test_terminate_stops_the_whole_tree_and_releases(self):
        self.interrupt(signal.SIGTERM)

    def test_an_interrupted_wait_runs_nothing_and_leaves_the_holder(self):
        self.someone_else()
        marker = self.temp / "ran"
        options = {} if POSIX else {"creationflags": subprocess.CREATE_NEW_PROCESS_GROUP}
        run = Run(self, ["run", "--", sys.executable, "-c", HOLD, str(marker), str(self.gate)],
                  {}, **options)
        wait_until(lambda: "waiting" in run.err, "it waits")
        run.process.send_signal(signal.SIGINT if POSIX else signal.CTRL_BREAK_EVENT)
        self.assertGreater(run.code(), 128)
        self.assertFalse(marker.exists())
        self.assertIn("other/branch", self.content())

    def test_processes_left_behind_are_stopped_when_the_command_ends(self):
        beats = self.temp / "beats"
        self.gate.touch()
        run = self.python(SPAWN, BEAT, beats, self.gate)
        self.assertEqual(0, run.code())
        self.assertIn("left processes running", run.err)
        self.assert_stops_growing(beats)


class StaleAndLost(LockCase):
    def test_a_stale_lock_is_taken_over(self):
        self.someone_else(age=1000)
        run = self.python("print('ran')")
        self.assertEqual(0, run.code())
        self.assertIn("took over a stale lock from branch 'other/branch'", run.err)

    def test_a_lock_is_not_taken_over_before_it_is_stale(self):
        self.someone_else(age=100)
        run = self.python("print('ran')", LIMITFUL_LOCK_TEST_STALE="120")
        wait_until(lambda: run.err.count("waiting") >= 3, "it waits")
        self.assertEqual("", run.out)
        then = time.time() - 121  # only the time: a rewrite could be read half done
        os.utime(str(self.lock_path), (then, then))
        self.assertEqual(0, run.code())

    def test_the_holder_keeps_updating_the_modified_time(self):
        self.hold()
        os.utime(str(self.lock_path), (0, 0))
        wait_until(lambda: time.time() - self.lock_path.stat().st_mtime < 30, "a heartbeat")

    def test_a_holder_that_lost_ownership_stops_its_command_and_fails(self):
        beats = self.temp / "beats"
        run = self.python(SPAWN, BEAT, beats, self.gate)
        wait_until(lambda: size(beats) > 0, "the grandchild runs")
        self.someone_else()
        self.assertEqual(75, run.code())
        self.assertIn("lost ownership", run.err)
        self.assert_stops_growing(beats)
        self.assertIn("token=theirs", self.content())

    def test_ownership_lost_just_before_the_command_ends_still_fails(self):
        code = (
            "import sys\n"
            "with open(sys.argv[1], 'w') as out: out.write('other/branch\\ntoken=theirs\\n')\n"
        )
        run = self.python(code, self.lock_path, LIMITFUL_LOCK_TEST_HEARTBEAT="30")
        self.assertEqual(75, run.code(), run.err)
        self.assertIn("token=theirs", self.content())

    @unittest.skipUnless(POSIX, "needs SIGSTOP")
    def test_a_frozen_holder_is_replaced_and_stops_when_it_wakes(self):
        first = self.hold("first", LIMITFUL_LOCK_TEST_STALE="1")
        first.process.send_signal(signal.SIGSTOP)
        second = self.hold("second", LIMITFUL_LOCK_TEST_STALE="1")
        first.process.send_signal(signal.SIGCONT)
        self.assertEqual(75, first.code())
        self.assertIn(f"pid={second.process.pid}", self.content())

    def test_a_killed_holder_is_replaced_once_stale(self):
        beats = self.temp / "beats"
        run = self.python(SPAWN, BEAT, beats, self.gate, LIMITFUL_LOCK_TEST_STALE="1")
        wait_until(lambda: size(beats) > 0, "the grandchild runs")
        run.process.kill()
        run.process.wait(timeout=PATIENCE)
        self.assertIn("feature/x", self.content())
        if POSIX:  # nothing can act for a killed wrapper; do its part for it
            try:
                os.kill(int(Path(f"{beats}.pid").read_text()), signal.SIGKILL)
            except ProcessLookupError:
                pass
        else:  # on Windows the Job Object closes with the wrapper
            self.assert_stops_growing(beats)
        successor = self.python("print('ran')", LIMITFUL_LOCK_TEST_STALE="1")
        self.assertEqual(0, successor.code())
        self.assertIn("took over a stale lock", successor.err)

    def test_the_reaper_frees_only_a_stale_lock(self):
        self.someone_else()
        self.tool("reap")
        self.assertIn("other/branch", self.content())
        self.someone_else(age=1000)
        self.assertIn("[stale]", self.tool("status").out)
        self.assertIn("freed a stale lock", self.tool("reap").err)
        self.assertEqual("", self.content())
        self.assertTrue(self.tool("status").out.startswith("free"))


class SwitchAndCaps(LockCase):
    SHOW = (
        "import json, os\n"
        "names = ['GOMAXPROCS', 'GOFLAGS', 'CARGO_BUILD_JOBS', 'VITEST_MAX_WORKERS',"
        " 'DOTNET_PROCESSOR_COUNT', 'TURBO_ENV_MODE']\n"
        "shown = {name: os.environ.get(name) for name in names}\n"
        "if hasattr(os, 'sched_getaffinity'): shown['cpus'] = len(os.sched_getaffinity(0))\n"
        "if hasattr(os, 'getpriority'): shown['nice'] = os.getpriority(os.PRIO_PROCESS, 0)\n"
        "if os.name == 'nt':\n"
        "    import ctypes\n"
        "    kernel = ctypes.WinDLL('kernel32')\n"
        "    kernel.GetCurrentProcess.restype = ctypes.c_void_p\n"
        "    kernel.GetPriorityClass.argtypes = [ctypes.c_void_p]\n"
        "    kernel.GetProcessAffinityMask.argtypes = [ctypes.c_void_p] * 3\n"
        "    me, own, system = kernel.GetCurrentProcess(), ctypes.c_size_t(), ctypes.c_size_t()\n"
        "    kernel.GetProcessAffinityMask(me, ctypes.byref(own), ctypes.byref(system))\n"
        "    shown['cpus'] = bin(own.value).count('1')\n"
        "    shown['priority'] = kernel.GetPriorityClass(me)\n"
        "print(json.dumps(shown))\n"
    )

    def shown(self, **settings):
        run = self.python(self.SHOW, **settings)
        self.assertEqual(0, run.code(), run.err)
        return json.loads(run.out)

    def test_the_switch_runs_the_command_with_no_lock_and_no_caps(self):
        self.someone_else()
        before = self.content()
        shown = self.shown(LIMITFUL_LOCK="off")
        self.assertIsNone(shown["GOMAXPROCS"])
        self.assertIsNone(shown["GOFLAGS"])
        self.assertEqual(before, self.content())

    def test_the_switch_keeps_the_exit_code(self):
        run = self.python("raise SystemExit(5)", LIMITFUL_LOCK="off")
        self.assertEqual(5, run.code())
        self.assertFalse(self.directory.exists())

    def test_any_other_value_of_the_switch_is_rejected(self):
        run = self.python("print('ran')", LIMITFUL_LOCK="0")
        self.assertEqual(2, run.code())
        self.assertEqual("", run.out)

    def test_half_the_cores_by_default(self):
        cores = len(os.sched_getaffinity(0)) if hasattr(os, "sched_getaffinity") else os.cpu_count()
        half = max(1, cores // 2)
        shown = self.shown()
        self.assertEqual(str(max(4, half)), shown["GOMAXPROCS"])  # never below 4
        self.assertEqual(f"-p={half}", shown["GOFLAGS"])
        self.assertEqual(str(half), shown["CARGO_BUILD_JOBS"])
        self.assertEqual("loose", shown["TURBO_ENV_MODE"])  # or Turbo drops the rest
        if "cpus" in shown:
            self.assertEqual(half, shown["cpus"])
        if "nice" in shown:
            self.assertGreaterEqual(shown["nice"], 10)
        if not POSIX:
            self.assertEqual(0x4000, shown["priority"])  # below normal

    def test_the_caps_can_be_overridden(self):
        shown = self.shown(LIMITFUL_LOCK_JOBS="1", GOMAXPROCS="7", GOFLAGS="-mod=readonly")
        self.assertEqual("7", shown["GOMAXPROCS"])
        self.assertEqual("-mod=readonly -p=1", shown["GOFLAGS"])
        self.assertEqual("1", shown["DOTNET_PROCESSOR_COUNT"])

    def test_a_nonsense_job_count_is_rejected(self):
        run = self.python("print('ran')", LIMITFUL_LOCK_JOBS="many")
        self.assertEqual(1, run.code())
        self.assertIn("LIMITFUL_LOCK_JOBS", run.err)
        self.assertEqual("", run.out)

    def test_a_nested_run_uses_its_parents_lock(self):
        run = self.start(
            sys.executable, str(TOOL), "run", "--", sys.executable, "-c", "raise SystemExit(4)")
        self.assertEqual(4, run.code(), run.err)
        self.assertNotIn("waiting", run.err)

    @unittest.skipUnless(POSIX, "the process tree is only read on POSIX")
    def test_a_nested_run_that_lost_its_environment_does_not_wait_for_its_parent(self):
        code = (
            "import os, subprocess, sys\n"
            "env = {k: v for k, v in os.environ.items() if k != 'LIMITFUL_LOCK_HELD'}\n"
            "sys.exit(subprocess.call(\n"
            "    [sys.executable, sys.argv[1], 'run', '--', sys.executable, '-c', 'pass'], env=env))\n"
        )
        run = self.python(code, TOOL)
        self.assertEqual(0, run.code(), run.err)
        self.assertNotIn("waiting", run.err)

    @unittest.skipUnless(sys.platform.startswith("linux"), "needs the Linux subreaper")
    def test_a_command_can_wait_for_a_process_it_killed_to_vanish(self):
        pid_file = self.temp / "pid"
        # The middle process leaves at once, so the sleeper is handed to the wrapper.
        middle = (
            "import subprocess, sys\n"
            "child = subprocess.Popen(['sleep', '60'])\n"
            "open(sys.argv[1], 'w').write(str(child.pid))\n"
        )
        code = (
            "import os, signal, subprocess, sys, time\n"
            "subprocess.check_call([sys.executable, '-c', sys.argv[1], sys.argv[2]])\n"
            "pid = int(open(sys.argv[2]).read())\n"
            "os.kill(pid, signal.SIGKILL)\n"
            "for _ in range(500):\n"
            "    try: os.kill(pid, 0)\n"
            "    except ProcessLookupError: sys.exit(0)\n"
            "    time.sleep(0.02)\n"
            "sys.exit(9)\n"
        )
        run = self.python(code, middle, pid_file)
        self.assertEqual(0, run.code(), run.err)

    def test_a_token_left_over_from_an_earlier_run_does_not_skip_the_lock(self):
        self.someone_else()
        run = self.python("print('ran')", LIMITFUL_LOCK_HELD="long-gone")
        wait_until(lambda: "waiting" in run.err, "it waits")
        self.assertEqual("", run.out)


@unittest.skipUnless(POSIX, "uses a stand-in crontab")
class CronSchedule(LockCase):
    FAKE = """#!/bin/sh
case "$1" in
-l) [ -f "$FAKE_CRONTAB" ] || { echo "${FAKE_ERROR:-no crontab for you}" >&2; exit 1; }
    cat "$FAKE_CRONTAB" ;;
-r) rm -f "$FAKE_CRONTAB" ;;
-) cat >"$FAKE_CRONTAB" ;;
esac
"""

    def setUp(self):
        super().setUp()
        binaries = self.temp / "bin"
        binaries.mkdir()
        fake = binaries / "crontab"
        fake.write_text(self.FAKE)
        fake.chmod(0o755)
        self.table = self.temp / "crontab.txt"
        self.settings = {
            "PATH": f"{binaries}{os.pathsep}{os.environ['PATH']}",
            "FAKE_CRONTAB": str(self.table),
        }

    def test_install_is_repeatable_and_uninstall_keeps_other_entries(self):
        self.table.write_text("0 1 * * * backup\n")
        for _ in range(2):
            self.assertEqual(0, self.tool("install-reaper", **self.settings).process.returncode)
        lines = self.table.read_text().splitlines()
        self.assertEqual(2, len(lines))
        self.assertEqual("0 1 * * * backup", lines[0])
        self.assertTrue(lines[1].startswith("* * * * * "))

        self.someone_else(age=1000)
        command = lines[1].split(" ", 5)[5]  # what cron would hand to sh
        subprocess.run(["sh", "-c", command], check=True, env={}, cwd="/")
        self.assertEqual("", self.content())

        self.tool("uninstall-reaper", **self.settings)
        self.assertEqual("0 1 * * * backup\n", self.table.read_text())
        self.assertFalse((self.directory / schedule.SCRIPT_NAME).exists())
        self.assertIn("not installed", self.tool("uninstall-reaper", **self.settings).err)

    def test_uninstall_leaves_no_crontab_where_there_was_none(self):
        self.tool("install-reaper", **self.settings)
        self.tool("uninstall-reaper", **self.settings)
        self.assertFalse(self.table.exists())

    def test_an_unreadable_crontab_is_not_overwritten(self):
        run = self.tool("install-reaper", FAKE_ERROR="permission denied", **self.settings)
        self.assertEqual(1, run.process.returncode)
        self.assertFalse(self.table.exists())


@unittest.skipIf(POSIX, "Windows command lines")
class CmdWithoutGitBash(unittest.TestCase):
    """From PowerShell `sh` is usually not on PATH, and cmd.exe runs the line."""

    def test_quotes_reach_the_command_as_written(self):
        with mock.patch.object(process.shutil, "which", return_value=None):
            line = process.shell_command(
                f'"{sys.executable}" -c "import sys; print(sys.argv[1])" "a b|c"')
        done = subprocess.run(
            line, stdout=subprocess.PIPE, universal_newlines=True, check=True)
        self.assertEqual("a b|c", done.stdout.strip())


class TaskSchedulerCommand(unittest.TestCase):
    def test_runs_the_reaper_every_minute(self):
        command = schedule.schtasks_create(r"C:\Py 3\pythonw.exe", Path("reaper.py"))
        self.assertEqual("MINUTE", command[command.index("/SC") + 1])
        self.assertEqual("1", command[command.index("/MO") + 1])
        self.assertEqual(
            r'"C:\Py 3\pythonw.exe" "reaper.py" reap', command[command.index("/TR") + 1])


class Makefile(LockCase):
    UNLOCKED = {"help", "doctor", "locked", "lock-status", "lock-reap",
                "lock-reaper-install", "lock-reaper-uninstall"}

    def test_every_other_recipe_goes_through_the_lock(self):
        target, unwrapped = None, []
        text = (ROOT / "Makefile").read_text().replace("\\\n", " ")  # join continuations
        for line in text.splitlines():
            rule = re.match(r"^([A-Za-z0-9_-]+):(?!=)", line)
            if rule:
                target = rule.group(1)
            elif line.startswith("\t") and target not in self.UNLOCKED:
                if not line.startswith("\t$(HEAVY) "):
                    unwrapped.append((target, line.strip()))
        self.assertEqual([], unwrapped)

    def make(self, *arguments, **settings):
        return subprocess.run(
            ["make", "--no-print-directory", "-C", str(ROOT)] + list(arguments),
            env=self.environment(**settings), stdout=subprocess.PIPE, stderr=subprocess.PIPE,
            universal_newlines=True, timeout=PATIENCE,
        )

    @unittest.skipUnless(shutil.which("make"), "make is not installed")
    def test_make_locked_runs_the_command_under_the_lock_with_dollars_intact(self):
        result = self.temp / "result"
        command = f"V=ok; printf '%s' \"$V\" >'{result.as_posix()}'; cat '{self.lock_path.as_posix()}'"
        done = self.make("locked", f"CMD={command}")
        self.assertEqual(0, done.returncode, done.stderr)
        self.assertEqual("ok", result.read_text())
        self.assertIn("token=", done.stdout)
        self.assertEqual("", self.content())

    @unittest.skipUnless(shutil.which("make"), "make is not installed")
    def test_make_locked_without_a_command_fails(self):
        self.assertNotEqual(0, self.make("locked").returncode)

    @unittest.skipUnless(shutil.which("make"), "make is not installed")
    def test_make_targets_follow_the_switch(self):
        self.assertIn("scripts/heavy_lock run --", self.make("-n", "test").stdout)
        off = self.make("-n", "test", LIMITFUL_LOCK="off").stdout
        self.assertNotIn("heavy_lock", off)
        self.assertIn("dotnet test", off)


if __name__ == "__main__":
    unittest.main()
