"""Runs one command with capped parallelism and low priority, and stops its whole tree.

On Linux the wrapper becomes the "subreaper" of everything below it, so a process that
detaches from its parent is still found and stopped. On Windows the command runs inside
a Job Object, which also stops the tree if the wrapper itself is killed.
"""

from __future__ import annotations

import os
import shutil
import signal
import subprocess
import sys
import time
from typing import Dict, List, Mapping, Optional, Set, Union

NICENESS = 10
GRACE_SECONDS = 5.0
# go/redis on feat/go-v1 has a test that fails with fewer. CPU use is still bounded by
# the affinity mask, whatever the number of Go's scheduler threads.
GO_MIN_PROCS = 4
# An argument list, or for cmd.exe the command line exactly as it must receive it.
Command = Union[List[str], str]


def usable_cpus() -> List[int]:
    if hasattr(os, "sched_getaffinity"):
        return sorted(os.sched_getaffinity(0))
    return list(range(os.cpu_count() or 2))


def job_limit(environment: Mapping[str, str]) -> int:
    """Half the cores, unless LIMITFUL_LOCK_JOBS says otherwise."""
    raw = environment.get("LIMITFUL_LOCK_JOBS")
    if not raw:
        return max(1, len(usable_cpus()) // 2)
    if not raw.isdigit() or int(raw) < 1:
        raise ValueError(f"LIMITFUL_LOCK_JOBS must be a positive whole number, not '{raw}'")
    return int(raw)


def capped_environment(environment: Mapping[str, str], jobs: int) -> Dict[str, str]:
    """A value the caller has already set wins over the cap."""
    count = str(jobs)
    caps = {
        "GOMAXPROCS": str(max(jobs, GO_MIN_PROCS)),
        "CARGO_BUILD_JOBS": count,
        "RUST_TEST_THREADS": count,
        "VITEST_MAX_WORKERS": count,
        "TURBO_CONCURRENCY": "1",  # one package at a time, each with `jobs` workers
        # Turbo's strict mode would keep every variable here from its tasks.
        "TURBO_ENV_MODE": "loose",
        "PYTEST_XDIST_AUTO_NUM_WORKERS": count,
        "UV_CONCURRENT_BUILDS": count,
        "RAYON_NUM_THREADS": count,
        "DOTNET_PROCESSOR_COUNT": count,  # also MSBuild's default -maxcpucount
        # Build servers outlive a command and sit outside its tree: no cap, no stop.
        "MSBUILDDISABLENODEREUSE": "1",
        "DOTNET_CLI_USE_MSBUILD_SERVER": "0",
        "UseSharedCompilation": "false",
    }
    result = dict(environment)
    for name, value in caps.items():
        result.setdefault(name, value)
    flags = result.get("GOFLAGS", "").split()
    if not any(flag == "-p" or flag.startswith("-p=") for flag in flags):
        result["GOFLAGS"] = " ".join(flags + [f"-p={count}"])
    return result


def resolve(argv: Command) -> Command:
    """Windows starts only .exe and .cmd files itself; Git Bash's `sh` runs the rest."""
    if isinstance(argv, str):
        return argv
    if os.name != "nt":
        return list(argv)
    found = shutil.which(argv[0])
    if found and found.lower().endswith((".exe", ".cmd", ".bat", ".com")):
        return [found] + list(argv[1:])
    shell = shutil.which("sh")
    if not shell:
        return list(argv)
    return [shell, "-c", 'exec "$@"', "sh"] + list(argv)


def shell_command(text: str) -> Command:
    if os.name != "nt":
        return ["sh", "-c", text]
    shell = shutil.which("sh")
    if shell:
        return [shell, "-c", text]
    # A string, because Python would escape quotes in a way cmd.exe does not read.
    return f'cmd.exe /d /s /c "{text}"'


def ancestors() -> Set[int]:
    """The processes this one descends from. Empty on Windows."""
    if os.name == "nt":
        return set()
    table = _process_table()
    found: Set[int] = set()
    pid = os.getppid()
    while pid in table and pid not in found:
        found.add(pid)
        pid = table[pid][0]
    return found


def start(argv: Command, environment: Mapping[str, str], jobs: int) -> "Tree":
    tree = _JobTree if os.name == "nt" else _PosixTree
    return tree(resolve(argv), dict(environment), jobs)


class Tree:
    """The command and everything it starts."""

    process: subprocess.Popen

    def poll(self) -> Optional[int]:
        return self.process.poll()

    def leftovers(self) -> bool:
        raise NotImplementedError

    def collect_orphans(self) -> None:
        """Called while the command runs."""

    def stop(self) -> None:
        raise NotImplementedError

    def close(self) -> None:
        pass


class _PosixTree(Tree):
    def __init__(self, argv: Command, environment: Dict[str, str], jobs: int) -> None:
        _become_subreaper()
        cpus = usable_cpus()[:jobs]

        def lower_priority() -> None:
            current = os.getpriority(os.PRIO_PROCESS, 0)
            os.setpriority(os.PRIO_PROCESS, 0, max(current, NICENESS))
            if hasattr(os, "sched_setaffinity"):
                os.sched_setaffinity(0, cpus)

        # Same process group as the wrapper, so that a signal to the group reaches both.
        self.process = subprocess.Popen(argv, env=environment, preexec_fn=lower_priority)

    def collect_orphans(self) -> None:
        """Reaps finished processes that were handed to this one as their subreaper.

        Until then they are zombies, and a command that waits for one to vanish never ends.
        """
        if not hasattr(os, "waitid"):
            return
        while True:
            try:
                done = os.waitid(os.P_ALL, 0, os.WEXITED | os.WNOHANG | os.WNOWAIT)
            except ChildProcessError:
                return
            if done is None:
                return
            if done.si_pid == self.process.pid:
                self.process.poll()  # its exit code must go to Popen
            else:
                os.waitpid(done.si_pid, 0)

    def _running(self) -> List[int]:
        """Live descendants. Finished orphans are collected on the way."""
        self.process.poll()
        table = _process_table()
        children: Dict[int, List[int]] = {}
        for pid, (parent, _) in table.items():
            children.setdefault(parent, []).append(pid)
        running, pending = [], list(children.get(os.getpid(), []))
        while pending:
            pid = pending.pop()
            pending.extend(children.get(pid, []))
            parent, state = table[pid]
            if state != "Z":
                running.append(pid)
            elif parent == os.getpid() and pid != self.process.pid:
                try:
                    os.waitpid(pid, os.WNOHANG)
                except ChildProcessError:
                    pass
        return running

    def leftovers(self) -> bool:
        deadline = time.monotonic() + 0.5  # the last members of a pipeline may be exiting
        while self._running():
            if time.monotonic() >= deadline:
                return True
            time.sleep(0.02)
        return False

    def stop(self) -> None:
        asked = set()
        deadline = time.monotonic() + GRACE_SECONDS
        pids = self._running()
        while pids and time.monotonic() < deadline:
            for pid in set(pids) - asked:
                _signal(pid, signal.SIGTERM)
                _signal(pid, signal.SIGCONT)
                asked.add(pid)
            time.sleep(0.02)
            pids = self._running()
        deadline = time.monotonic() + GRACE_SECONDS
        while pids and time.monotonic() < deadline:
            for pid in pids:
                _signal(pid, signal.SIGKILL)
            time.sleep(0.02)
            pids = self._running()
        if pids:
            print(f"[heavy-lock] could not stop processes {pids}", file=sys.stderr)


def _signal(pid: int, number: int) -> None:
    try:
        os.kill(pid, number)
    except (ProcessLookupError, PermissionError):
        pass


def _become_subreaper() -> None:
    if sys.platform.startswith("linux"):
        import ctypes

        ctypes.CDLL(None).prctl(36, 1, 0, 0, 0)  # PR_SET_CHILD_SUBREAPER


def _process_table() -> "Dict[int, tuple[int, str]]":
    """pid -> (parent pid, state letter)."""
    table = {}
    if os.path.isdir("/proc/self"):
        for name in os.listdir("/proc"):
            if not name.isdigit():
                continue
            try:
                with open(f"/proc/{name}/stat", "rb") as handle:
                    # The command name, in brackets, may itself contain spaces.
                    fields = handle.read().rsplit(b")", 1)[1].split()
            except OSError:
                continue
            table[int(name)] = (int(fields[1]), fields[0].decode())
        return table
    listing = subprocess.Popen(
        ["ps", "-A", "-o", "pid=,ppid=,stat="], stdout=subprocess.PIPE, universal_newlines=True
    )
    output, _ = listing.communicate()
    for line in output.splitlines():
        pid, parent, state = line.split()[:3]
        table[int(pid)] = (int(parent), state[0])
    table.pop(listing.pid, None)  # `ps` lists itself
    return table


class _JobTree(Tree):
    def __init__(self, argv: Command, environment: Dict[str, str], jobs: int) -> None:
        import ctypes
        from ctypes import wintypes

        self._ctypes = ctypes
        kernel = ctypes.WinDLL("kernel32", use_last_error=True)
        kernel.CreateJobObjectW.restype = wintypes.HANDLE
        kernel.CreateJobObjectW.argtypes = [ctypes.c_void_p, wintypes.LPCWSTR]
        kernel.SetInformationJobObject.argtypes = [
            wintypes.HANDLE, ctypes.c_int, ctypes.c_void_p, wintypes.DWORD]
        kernel.QueryInformationJobObject.argtypes = [
            wintypes.HANDLE, ctypes.c_int, ctypes.c_void_p, wintypes.DWORD, ctypes.c_void_p]
        kernel.AssignProcessToJobObject.argtypes = [wintypes.HANDLE, wintypes.HANDLE]
        kernel.TerminateJobObject.argtypes = [wintypes.HANDLE, wintypes.UINT]
        kernel.CloseHandle.argtypes = [wintypes.HANDLE]
        kernel.GetCurrentProcess.restype = wintypes.HANDLE
        kernel.GetProcessAffinityMask.argtypes = [
            wintypes.HANDLE, ctypes.POINTER(ctypes.c_size_t), ctypes.POINTER(ctypes.c_size_t)]
        self._kernel = kernel

        class Basic(ctypes.Structure):
            _fields_ = [
                ("PerProcessUserTimeLimit", ctypes.c_int64),
                ("PerJobUserTimeLimit", ctypes.c_int64),
                ("LimitFlags", wintypes.DWORD),
                ("MinimumWorkingSetSize", ctypes.c_size_t),
                ("MaximumWorkingSetSize", ctypes.c_size_t),
                ("ActiveProcessLimit", wintypes.DWORD),
                ("Affinity", ctypes.c_size_t),
                ("PriorityClass", wintypes.DWORD),
                ("SchedulingClass", wintypes.DWORD),
            ]

        class Extended(ctypes.Structure):
            _fields_ = [
                ("BasicLimitInformation", Basic),
                ("IoInfo", ctypes.c_uint64 * 6),
                ("ProcessMemoryLimit", ctypes.c_size_t),
                ("JobMemoryLimit", ctypes.c_size_t),
                ("PeakProcessMemoryUsed", ctypes.c_size_t),
                ("PeakJobMemoryUsed", ctypes.c_size_t),
            ]

        own, system = ctypes.c_size_t(), ctypes.c_size_t()
        kernel.GetProcessAffinityMask(
            kernel.GetCurrentProcess(), ctypes.byref(own), ctypes.byref(system))
        bits = [1 << bit for bit in range(ctypes.sizeof(own) * 8) if own.value & (1 << bit)]

        limits = Extended()
        basic = limits.BasicLimitInformation
        basic.LimitFlags = 0x2000 | 0x20  # KILL_ON_JOB_CLOSE | PRIORITY_CLASS
        basic.PriorityClass = 0x4000  # BELOW_NORMAL_PRIORITY_CLASS
        if bits:
            basic.LimitFlags |= 0x10  # AFFINITY
            basic.Affinity = sum(bits[:jobs])

        self._job = kernel.CreateJobObjectW(None, None)
        if not self._job or not kernel.SetInformationJobObject(
                self._job, 9, ctypes.byref(limits), ctypes.sizeof(limits)):
            raise ctypes.WinError(ctypes.get_last_error())

        # Suspended until it is in the job, so that no child of it can be born outside.
        self.process = subprocess.Popen(argv, env=environment, creationflags=0x4)
        handle = wintypes.HANDLE(int(self.process._handle))
        if not kernel.AssignProcessToJobObject(self._job, handle):
            error = ctypes.get_last_error()
            self.process.kill()
            raise ctypes.WinError(error)
        resume = ctypes.WinDLL("ntdll").NtResumeProcess
        resume.argtypes = [wintypes.HANDLE]
        resume.restype = ctypes.c_long
        status = resume(handle)
        if status:
            self.process.kill()
            raise OSError(f"could not resume the command (NTSTATUS {status & 0xFFFFFFFF:#x})")

    def _active(self) -> int:
        ctypes = self._ctypes

        class Accounting(ctypes.Structure):
            _fields_ = [
                ("Times", ctypes.c_int64 * 4),
                ("TotalPageFaultCount", ctypes.c_uint32),
                ("TotalProcesses", ctypes.c_uint32),
                ("ActiveProcesses", ctypes.c_uint32),
                ("TotalTerminatedProcesses", ctypes.c_uint32),
            ]

        info = Accounting()
        if not self._kernel.QueryInformationJobObject(
                self._job, 1, ctypes.byref(info), ctypes.sizeof(info), None):
            return 0
        return info.ActiveProcesses

    def leftovers(self) -> bool:
        deadline = time.monotonic() + 0.5
        while self._active():
            if time.monotonic() >= deadline:
                return True
            time.sleep(0.02)
        return False

    def stop(self) -> None:
        self._kernel.TerminateJobObject(self._job, 1)
        deadline = time.monotonic() + GRACE_SECONDS
        while self._active() and time.monotonic() < deadline:
            time.sleep(0.02)
        self.process.wait(timeout=GRACE_SECONDS)

    def close(self) -> None:
        self._kernel.CloseHandle(self._job)
