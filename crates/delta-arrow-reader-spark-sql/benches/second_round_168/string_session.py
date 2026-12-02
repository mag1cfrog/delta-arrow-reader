"""Verify the string statements and record paired ordinary and batch profile observations."""
import argparse
import gzip
import json
from pathlib import Path
from statistics import median
import sys
import time

sys.dont_write_bytecode = True
BENCHES = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(BENCHES / "macos_closing"))
from function_proof import build, cells, legacy_runner, observe
from statements import archive, check_host, emit, session
from string_profile import PHASES
from native import bounded_timeout, call

MODES = ("native", "spark-off", "spark-on")


def read_export(binary, argv, folder, deadline):
    status, records = call(binary, argv, folder, bounded_timeout(deadline, 300))
    if status != "ok" or len(records) != 1:
        raise ValueError(f"export status {status}")
    return records[0]


def preflight(args, cfg):
    args.output.mkdir()
    fixture = args.fixture / "delta-snapshot"
    assert build.digest(args.fixture / "fixture-proof.json") == cfg["fixture_proof_sha256"]
    reports = BENCHES / "reports"
    manifest = BENCHES / "functions/manifest.json"
    cases = {c["id"]: c for c in cells.read(manifest)["functions"]}
    with gzip.open(reports / "closing-168-macos-function-proof.jsonl.gz", "rt") as f:
        previous = {r["id"]: r["final"] for line in f if (r := json.loads(line))["id"] in cfg["functions"]}
    with gzip.open(reports / "closing-168-macos-sf1-proof.json.gz", "rt") as f:
        recorded = json.load(f)["observed"]["candidate"]
    out = {"source": cfg["source"], "cases": {}}
    deadline = time.monotonic() + cfg["preflight_seconds"]
    with legacy_runner("functions/run.py") as runner:
        for case in cfg["functions"]:
            expected = previous[case]["outcomes"]
            current = {}
            for tag, binary in (("ordinary", args.proof), ("profile", args.profile)):
                current[tag] = observe(binary / "functions", cases[case], manifest,
                                       args.output / tag / case, deadline, runner)["outcomes"]
            same = all(current[tag] == expected for tag in current)
            same &= all(expected[m] == expected["native"] for m in MODES)
            out["cases"][case] = {"eligible": same, "expected": expected, "observed": current}
    with legacy_runner("execution/run.py") as runner:
        for case in cfg["strings"]:
            entry = {"eligible": True, "modes": {}}
            out["cases"][case] = entry
            for mode in MODES:
                old = recorded[f"strings/{case}/{mode}"]
                reference = args.reference / "candidate/strings" / case / mode / "result.arrow"
                assert build.digest(reference) == old["ipc_sha256"]
                evidence = []
                entry["modes"][mode] = evidence
                for tag, directory in (("ordinary", args.ordinary), ("profile", args.profile)):
                    work = args.output / tag / case / mode
                    binary = directory / "execution"
                    current = read_export(binary, [*cells.PREFIX["strings"], "preflight", fixture,
                                                   work, mode, case], work, deadline)
                    result = Path(current["ipc_path"])
                    assert result.resolve().is_relative_to(work.resolve())
                    proof = read_export(binary, ["compare", reference, result],
                                        work / "comparison", deadline)
                    same = all(current[k] == old[k] for k in ("rows", "sql_schema", "arrow_types", "output_partitions"))
                    same &= proof["equal"] and proof["rows_compared"] == old["rows"]
                    runner["require_same_source_io"](current["source_io"], old["source_io"])
                    evidence.append({"release": tag, "rows": current["rows"], "types": current["arrow_types"],
                                     "schema": current["sql_schema"], "reference_sha256": old["ipc_sha256"],
                                     "observed_sha256": build.digest(result), "rows_compared": proof["rows_compared"],
                                     "equal": same})
                    entry["eligible"] &= same
                    result.unlink()
    cells.write(args.output / "eligibility.json", out)


def samples_for(suite, records, cell, count, work, arm):
    if suite == "strings":
        row, = records
        samples = row["samples"]
        phases = [s["string_phases"] for s in samples] if arm.startswith("profile") else []
        values = [s["query_complete_ns"] for s in samples]
    else:
        _, samples = cells.function_samples("functions", records, cell, count)
        values = [s["increment_ns"] / s["input_rows"] for s in samples]
        phases = []
        if arm.startswith("profile"):
            with (work / "stderr.log").open() as f:
                snapshots = [json.loads(l.removeprefix("string-phases ")) for l in f if l.startswith("string-phases ")]
            assert len(snapshots) == count + 1
            phases = snapshots[1:]
    assert len(values) == count
    assert not arm.startswith("profile") or len(phases) == count
    return median(values), phases


def measure(args, cfg):
    args.output.mkdir()
    proof = cells.read(args.eligibility)
    assert proof["source"] == cfg["source"]
    series = {}
    deadline = time.monotonic() + cfg["session_seconds"]
    roots = ((args.output, "SESSION"), (args.fixture, "FIXTURE"), (BENCHES, "BENCHES"),
             (Path.home(), "LOCAL_ROOT"))
    tasks = [(suite, case, mode) for suite in ("strings", "functions")
             for case in cfg[suite] if proof["cases"][case]["eligible"] for mode in MODES]
    with session(args.protocol) as host, archive(args.output / "samples.jsonl.gz") as raw:
        emit(raw, {"kind": "session", **host, "protocol_sha256": build.digest(args.protocol),
                   "proof_sha256": build.digest(args.eligibility), "phases": PHASES}, roots)
        for block in range(1, 10):
            order = 1 if block % 2 else -1
            for suite, case, mode in tasks[::order]:
                cell = {"suite": suite, "id": case, "configuration": mode, "process_timeout_seconds": 300}
                key = f"{case}/{mode}"
                result = series.setdefault(key, {})
                for arm in ("ordinary-a", "profile-a", "ordinary-b", "profile-b")[::order]:
                    check_host()
                    work = args.output / str(block) / case / mode / arm
                    release = args.profile if arm.startswith("profile") else args.ordinary
                    status, records = cells.process(release, cell, 9, work,
                                                    {"snapshot": args.fixture / "delta-snapshot"}, deadline, block)
                    if status != "ok":
                        emit(raw, {"kind": "failure", "block": block, "cell": cell, "arm": arm, "status": status})
                        raise ValueError(f"process failed on {key}/{arm}: {status}")
                    value, phases = samples_for(suite, records, cell, 9, work, arm)
                    emit(raw, {"kind": "process", "block": block, "cell": cell, "arm": arm,
                               "records": records, "phase_samples": phases}, roots)
                    slot = result.setdefault(arm, {"wall": [], "phases": {}})
                    slot["wall"].append(value)
                    if phases:
                        for i, name in enumerate(PHASES):
                            scale = 1_000_000 if suite == "functions" else 1
                            slot["phases"].setdefault(name, []).append(median(v[i][0] / scale for v in phases))
            print(f"String attribution block {block}/9", flush=True)
    cells.write(args.output / "series.json", series)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=("preflight", "measure"))
    for name in ("protocol", "ordinary", "profile", "proof", "fixture", "reference", "eligibility", "output"):
        parser.add_argument(name, type=lambda v: Path(v).resolve())
    args = parser.parse_args()
    cfg = cells.read(args.protocol)
    assert args.protocol.read_text().strip() == build.git(BENCHES, "show",
                   f"HEAD:{args.protocol.relative_to(BENCHES.parents[2])}")
    for name, file in cfg["inputs"].items():
        assert build.digest(BENCHES / name) == file
    for directory, targets in ((args.ordinary, ("functions", "execution")),
                               (args.profile, ("functions", "execution")), (args.proof, ("functions",))):
        receipt = cells.read(directory / "receipt.json")
        assert receipt["source"] == cfg["source"]
        assert all(build.digest(directory / t) == receipt["binaries"][t] for t in targets)
    if args.action == "preflight":
        preflight(args, cfg)
    else:
        measure(args, cfg)
