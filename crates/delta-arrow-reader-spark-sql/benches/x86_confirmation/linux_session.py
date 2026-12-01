"""Apply #1687 Linux session conditions around the frozen benchmark processes."""

from contextlib import contextmanager
import fcntl
import json
import os
from pathlib import Path
import platform
from contextvars import ContextVar
import re
import resource
import signal
import subprocess
import tempfile
import time

HERE = Path(__file__).resolve().parent
BENCHES = HERE.parent
REPO = BENCHES.parents[2]
SCHEDULE = json.loads((BENCHES / "functions/schedule.json").read_bytes())
CPUS = set(SCHEDULE["cpus"])
LIMIT = SCHEDULE["address_space_bytes"]
COMPETING = {"cargo", "rustc", "cc1", "cc1plus", "clang", "clang++", "lld", "ld",
             "rust-lld", "functions", "functions_1406_driver", "execution", "planning",
             "planning_attribution", "nullif", "nullif_620", "pending_range_isolated",
             "array_contains", "bounded_windows", "dar", "selective-read-fixtures"}


SAMPLE_SINK = ContextVar("sample_sink", default=None)


@contextmanager
def capture_samples(handler):
    previous = SAMPLE_SINK.set(handler)
    try:
        yield
    finally:
        SAMPLE_SINK.reset(previous)


class SessionInterrupted(Exception):
    """The session has lost a required host condition and must start again."""


def on_mains():
    supplies = Path("/sys/class/power_supply")
    devices = {p: (p / "type").read_text().strip() for p in supplies.iterdir()}
    if any((p / "online").is_file() and (p / "online").read_text().strip() == "1"
           for p, kind in devices.items() if kind != "Battery"):
        return True
    # DMI type 3 is a desktop chassis; this NucBox has neither a battery nor AC telemetry.
    return not devices and Path("/sys/class/dmi/id/chassis_type").read_text().strip() == "3"


def host():
    cpu = re.search(r"^model name\s*:\s*(.*)$", Path("/proc/cpuinfo").read_text(), re.M)[1]
    if platform.system() != "Linux" or platform.machine() != "x86_64" or not on_mains():
        raise SessionInterrupted("Linux x86 mains power is required")
    if not CPUS <= os.sched_getaffinity(0):
        raise SessionInterrupted("required CPU set is unavailable")
    return {"cpu": cpu, "kernel": platform.release(), "governors": {
        str(n): Path(f"/sys/devices/system/cpu/cpu{n}/cpufreq/scaling_governor").read_text().strip()
        for n in sorted(CPUS)}, "rustc": subprocess.check_output(["rustc", "--version"], text=True).strip()}


def check_quiet(allowed_group=None):
    if not on_mains():
        raise SessionInterrupted("mains power was lost")
    for entry in Path("/proc").iterdir():
        if not entry.name.isdecimal():
            continue
        try:
            # Linux comm truncates at 15 bytes; read only the executable basename.
            try:
                name = (entry / "exe").readlink().name
            except PermissionError:
                name = (entry / "comm").read_text().strip()
            if (name in COMPETING or name in {"ld.lld", "ccache", "clang++", "x86_64-linux-gnu-ld"}) and os.getpgid(int(entry.name)) != allowed_group:
                raise SessionInterrupted(f"another build or benchmark is active ({name})")
        except (FileNotFoundError, PermissionError, ProcessLookupError):
            continue


def protocol_root(protocol):
    return Path(subprocess.check_output(["git", "-C", protocol.parent, "rev-parse", "--show-toplevel"],
                                        text=True).strip())


@contextmanager
def session(protocol):
    if not __debug__:
        raise RuntimeError("assertion checks are required")
    root = protocol_root(protocol)
    rel = protocol.resolve().relative_to(root)
    committed = subprocess.check_output(["git", "-C", root, "show", f"HEAD:{rel}"])
    if protocol.read_bytes() != committed:
        raise ValueError("session protocol differs from committed protocol")
    with (Path(tempfile.gettempdir()) / "dar-x86-1687-session.lock").open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        initial = host()
        check_quiet()
        yield initial
        check_quiet()
        if host() != initial:
            raise SessionInterrupted("host settings changed during the session")


def child_limits():
    os.sched_setaffinity(0, CPUS)
    resource.setrlimit(resource.RLIMIT_AS, (LIMIT, LIMIT))


def invoke(binary, args, timeout, *, settings=None):
    """Return complete JSON records and GNU time's per-process peak RSS in bytes."""
    check_quiet()
    with tempfile.TemporaryFile("w+b") as rss, tempfile.TemporaryFile("w+b") as stdout:
        command = ["/usr/bin/time", "-q", "-f", "%M", "-o", f"/proc/self/fd/{rss.fileno()}",
                   binary, *map(str, args)]
        start = time.monotonic()
        with subprocess.Popen(command, stdout=stdout, stderr=subprocess.DEVNULL, pass_fds=(rss.fileno(),),
                              start_new_session=True, preexec_fn=child_limits,
                              env={"PATH": os.defpath, "TZ": "UTC", **(settings or {})}) as process:
            status = "ok"
            interrupted = None
            try:
                while True:
                    remaining = timeout - (time.monotonic() - start)
                    if remaining <= 0:
                        status = "timeout"
                        break
                    try:
                        code = process.wait(timeout=min(remaining, 3))
                    except subprocess.TimeoutExpired:
                        check_quiet(process.pid)
                        continue
                    if code:
                        status = f"exit_{code}"
                    break
            except (SessionInterrupted, KeyboardInterrupt) as exc:
                interrupted = exc
                status = "interrupted"
            finally:
                if process.poll() is None:
                    os.killpg(process.pid, signal.SIGKILL)
                    process.wait()
        elapsed = time.monotonic() - start
        stdout.seek(0)
        records = [json.loads(line) for line in stdout if line.startswith(b"{") and line.endswith(b"\n")]
        rss.seek(0)
        value = rss.read().strip()
        peak = int(value) * 1024 if value.isdigit() else None
        handler = SAMPLE_SINK.get()
        if handler:
            handler(binary.name, status, records, peak)
        if interrupted is not None:
            raise interrupted
        if status == "ok" and not peak:
            raise RuntimeError("process peak RSS unavailable")
        return status, records, peak, elapsed
