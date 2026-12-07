"""Run a committed #1804 session and retain the power state and every sample."""

import argparse
from datetime import datetime, timezone
import hashlib
import json
from pathlib import Path
import re
import signal
import subprocess
import sys
import threading

HERE = Path(__file__).resolve().parent
BENCHES = HERE.parents[1]
UTC = timezone.utc

def power():
    source = subprocess.check_output(["pmset", "-g", "batt"], text=True).splitlines()[0]
    registry = subprocess.check_output(["ioreg", "-r", "-c", "IOPMrootDomain", "-d", "1"], text=True)
    settings = subprocess.check_output(["pmset", "-g"], text=True)
    lid = re.findall(r'"AppleClamshellState"\s*=\s*(Yes|No)', registry)
    mode = re.findall(r"(?m)^\s*powermode\s+(\d+)\s*$", settings)
    return dict(on_mains="'AC Power'" in source, lid_open=lid == ["No"], high_power=mode == ["2"])

def history(start, end):
    events = []
    with subprocess.Popen(["pmset", "-g", "log"], stdout=subprocess.PIPE, text=True) as process:
        for line in process.stdout:
            row = re.match(r"(\d{4}-\d\d-\d\d \d\d:\d\d:\d\d [+-]\d{4})\s+(\S+)\s+(.*)", line)
            if not row or row[1][:10] < start.astimezone().date().isoformat():
                continue
            event = row[2] if row[2] in ("Sleep", "Wake", "DarkWake") else None
            if not event and re.search(r"Using Batt|Now drawing from .Battery Power", row[3], re.I):
                event = "battery"
            if event:
                at = datetime.strptime(row[1], "%Y-%m-%d %H:%M:%S %z")
                if start.replace(microsecond=0) <= at <= end:
                    events.append(dict(at=at.astimezone(UTC).isoformat(), event=event))
        if process.wait():
            raise RuntimeError("Cannot verify power history")
    return events

def sha256(file):
    with file.open("rb") as source:
        return hashlib.file_digest(source, "sha256").hexdigest()

def main():
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("cause", type=int)
    cli.add_argument("work", type=Path)
    args = cli.parse_args()
    protocol = HERE / f"cause-{args.cause:02}.json"
    pair = args.work.resolve() / f"cause-{args.cause:02}"
    for file in (protocol, HERE / "protocol.md", Path(__file__).resolve()):
        committed = subprocess.check_output(["git", "show", "HEAD:./"+file.name], cwd=HERE)
        assert committed == file.read_bytes(), "The timing protocol must be committed"
    cfg = json.loads(protocol.read_bytes())
    proof = pair / "certified/after/proof.json"
    assert json.loads(proof.read_bytes())["protocol_sha256"] == sha256(protocol)
    for file, expected in cfg["inputs"].items():
        assert sha256(BENCHES / file) == expected
    for receipt in pair.glob("attempt-*/power.json"):
        if json.loads(receipt.read_bytes())["status"] == "complete":
            raise SystemExit("This pair already has a complete session")
    first = power()
    if not all(first.values()):
        raise SystemExit("AC power, an open lid and High Power mode are required")
    attempts = [int(p.name.removeprefix("attempt-")) for p in pair.glob("attempt-*") if p.is_dir()]
    path = pair / f"attempt-{max(attempts, default=0)+1:02}"
    path.mkdir()
    start = datetime.now(UTC)
    stop = threading.Event()
    transitions = []
    cmd = [sys.executable, "-B", "-u", BENCHES / "macos_closing/function_history.py", "measure",
           protocol, pair / "binding.json", path / "session", "--proof", pair / "certified"]
    with subprocess.Popen(cmd, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True) as process:
        def watch():
            while not stop.wait(2):
                try:
                    current = power()
                except (OSError, subprocess.SubprocessError):
                    current = {"read_failed": True}
                if current.get("read_failed") or not all(current.values()):
                    transitions.append(dict(at=datetime.now(UTC).isoformat(), observed=current))
                    if process.poll() is None:
                        process.send_signal(signal.SIGINT)
                    return
        observer = threading.Thread(target=watch)
        observer.start()
        try:
            for line in process.stdout:
                if re.fullmatch(r"Timeline block [1-9]/9, \d+ incomplete cells\s*", line):
                    print(line.strip(), flush=True)
            code = process.wait()
        finally:
            stop.set()
            observer.join()
    end = datetime.now(UTC)
    last = power()
    events = transitions + history(start, end)
    archive = path / "session/samples.jsonl.gz"
    status = "complete" if code == 0 else "harness_failure"
    if events or not all(last.values()):
        status = "invalid_power"
    receipt = dict(status=status, start=start.isoformat(), end=end.isoformat(), initial=first,
                   final=last, events=events, exit=code, protocol_sha256=sha256(protocol),
                   proof_sha256=sha256(proof), samples_sha256=sha256(archive) if archive.exists() else None)
    (path / "power.json").write_text(json.dumps(receipt, indent=2) + "\n")
    print("Cause", args.cause, path.name, status, flush=True)
    if status != "complete":
        sys.exit(1)

if __name__ == "__main__":
    main()
