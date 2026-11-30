"""Bind three native CLI builds and compare fresh processes over nine paired blocks."""

import argparse
from contextlib import contextmanager
import gzip
import json
from pathlib import Path
import shutil
from statistics import median
import subprocess
import sys
from time import monotonic, monotonic_ns

sys.dont_write_bytecode = True
from clean import command, digest, session
from cli import overlay
from native import legacy_runner, strip_controls

ARMS = ("primary", "aa-first", "aa-second")


def save(path, data):
    path.write_text(json.dumps(data, indent=2, sort_keys=True) + "\n")


@contextmanager
def timing_overlay(source):
    replacements = overlay(source)
    original = {path: path.read_bytes() for path in replacements}
    try:
        for path, content in replacements.items():
            path.write_text(content)
        yield {str(path.relative_to(source)): digest(path) for path in replacements}
    finally:
        for path, data in original.items():
            path.write_bytes(data)


def prepare(args, config):
    sources = dict(zip(config["sources"], args.sources, strict=True))
    for name, source in sources.items():
        assert command(source, "git", "rev-parse", "HEAD").strip() == config["sources"][name]
        assert not command(source, "git", "status", "--porcelain").strip()
        work = args.builds / name
        clean = json.loads((work / "receipt.json").read_text())
        target = work / "target"
        binary = target / config["target"] / "release" / "dar"
        ordinary = work / "dar-original"
        if not ordinary.exists():
            assert digest(binary) == clean["original_sha256"]
            shutil.copy2(binary, ordinary)
        assert digest(ordinary) == clean["original_sha256"]
        with timing_overlay(source) as overlay_hashes:
            from clean import release_settings
            result = subprocess.run(["cargo", "+" + config["toolchain"], "build", "--offline",
                                     "--locked", "--release", "-p", "delta-arrow-reader-cli",
                                     "--bin", "dar", "--target", config["target"], "--target-dir",
                                     str(target), "-j", str(config["jobs"])], cwd=source,
                                    env=release_settings(), capture_output=True, timeout=config["build_seconds"])
            assert result.returncode == 0, name + " QoS build failed"
            shutil.copy2(binary, work / "dar-startup")
        save(work / "startup-receipt.json", dict(build=name, source=clean["source"],
             ordinary_sha256=clean["original_sha256"], startup_sha256=digest(work / "dar-startup"),
             overlays=overlay_hashes))
        print("Prepared", name, flush=True)


def commands(runner, config, inputs, builds, output):
    commands_by_case = {}
    proof = {}
    for case in runner["MANIFEST"]["cases"]:
        name = case["id"]
        if name not in config["startup_cases"]:
            continue
        commands_by_case[name] = {}
        observations = []
        for build in config["sources"]:
            work = builds / build
            binary = work / "dar-startup"
            receipt = json.loads((work / "startup-receipt.json").read_text())
            assert receipt["source"] == config["sources"][build]
            assert digest(binary) == receipt["startup_sha256"]
            if build == "linked" and name == "version":
                for executable in (work / "dar-original", binary):
                    assert subprocess.run([executable, "--spark-proof-1561"], capture_output=True,
                                          timeout=config["process_seconds"]).returncode == 0
            for variant, executable in (("ordinary", work / "dar-original"), ("timing", binary)):
                rows = output / f"{name}-{build}-{variant}.json" if name != "version" else None
                preflight = strip_controls(runner["command"](executable, case, inputs, rows))
                r = subprocess.run(preflight, capture_output=True, timeout=config["process_seconds"])
                assert r.returncode == 0, build + " " + name + " preflight failed"
                runner["success_diagnostics"](r.stderr, case["kind"])
                observations.append(rows if rows is not None else r.stdout.decode())
            commands_by_case[name][build] = strip_controls(runner["command"](binary, case, inputs))
        if name == "version":
            assert len(set(observations)) == 1 and observations[0].startswith("dar ")
            proof[name] = observations[0].strip()
        else:
            comparisons = [runner["compare"](observations[0], other) for other in observations[1:]]
            assert all(value["status"] == "equal" for value in comparisons)
            proof[name] = comparisons
    assert set(commands_by_case) == set(config["startup_cases"])
    return commands_by_case, proof


def compare(samples, builds, cases):
    comparisons = []
    for case in cases:
        primary = {}
        floors = {}
        for build in builds:
            arms = {arm: [] for arm in ARMS}
            for arm in arms:
                for block in range(1, 10):
                    v = [s["elapsed_ns"] for s in samples if (s["case"], s["build"], s["arm"], s["block"])
                         == (case, build, arm, block)]
                    assert len(v) == 3
                    arms[arm].append(median(v))
            first, second = arms["aa-first"], arms["aa-second"]
            floors[build] = max(abs(median(first) - median(second)), (max(first) - min(first)) / 2,
                                (max(second) - min(second)) / 2)
            primary[build] = arms["primary"]
        for base, trial in (("stock", "forks-only"), ("stock", "linked"), ("forks-only", "linked")):
            floor = max(floors[base], floors[trial])
            change = median(y - x for x, y in zip(primary[base], primary[trial], strict=True))
            status = "slower" if change > floor else "faster" if change < -floor else "within floor"
            comparisons.append(dict(case=case, reference=base, trial=trial,
                reference_ns=median(primary[base]), trial_ns=median(primary[trial]),
                reference_floor_ns=floors[base], trial_floor_ns=floors[trial],
                paired_change_ns=change, floor_ns=floor, status=status))
    return comparisons


def measure(args, config):
    args.output.mkdir()
    inputs = args.output / "inputs"
    samples = []
    with legacy_runner("footprint/native.py") as runner:
        runner["MANIFEST"]["snapshot"] = str(args.snapshot)
        runner["write_query_inputs"](inputs)
        cmds, proof = commands(runner, config, inputs, args.builds, args.output)
        save(args.output / "preflight.json", proof)
        with session(args.protocol) as receipt, gzip.open(args.output / "samples.jsonl.gz", "xt") as raw:
            raw.write(json.dumps(dict(kind="session", **receipt)) + "\n")
            deadline = monotonic() + config["startup_seconds"]
            for block in range(1, config["blocks"] + 1):
                direction = 1 if block % 2 else -1
                for case in config["startup_cases"][::direction]:
                    for arm in ARMS[::direction]:
                        for build in list(config["sources"])[::direction]:
                            for n in range(1, config["startup_repeats"] + 1):
                                budget = min(config["process_seconds"], deadline - monotonic())
                                assert budget > 0
                                start = monotonic_ns()
                                r = subprocess.run(cmds[case][build], stdout=subprocess.DEVNULL,
                                                   stderr=subprocess.PIPE, timeout=budget)
                                elapsed = monotonic_ns() - start
                                row = dict(block=block, arm=arm, case=case, build=build, repeat=n,
                                           elapsed_ns=elapsed, exit_code=r.returncode)
                                raw.write(json.dumps(row) + "\n")
                                assert r.returncode == 0, (case, build)
                                runner["success_diagnostics"](r.stderr, "version" if case == "version" else "query")
                                samples.append(row)
                raw.flush()
                print("Startup block", block, flush=True)
    save(args.output / "decisions.json", compare(samples, config["sources"], config["startup_cases"]))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=("prepare", "measure"))
    for field in ("protocol", "builds"):
        parser.add_argument(field, type=lambda p: Path(p).resolve())
    parser.add_argument("--sources", nargs=3, type=lambda p: Path(p).resolve())
    parser.add_argument("--snapshot", type=lambda p: Path(p).resolve())
    parser.add_argument("--output", type=lambda p: Path(p).resolve())
    args = parser.parse_args()
    config = json.loads(args.protocol.read_text())
    if args.action == "prepare":
        assert args.sources
        prepare(args, config)
    else:
        assert args.snapshot and args.output and config["blocks"] == 9 and config["startup_repeats"] == 3
        measure(args, config)


if __name__ == "__main__":
    main()
