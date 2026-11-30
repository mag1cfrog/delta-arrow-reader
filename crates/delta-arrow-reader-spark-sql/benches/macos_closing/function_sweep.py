"""Measure the two frozen function releases in the same nine blocks."""

import argparse
from collections import defaultdict
import json
from pathlib import Path
import sys
import time

sys.dont_write_bytecode = True
HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent / "macos_baseline"))
import cells
from build import digest
from native import BENCHES, archive, check_host, emit, legacy_runner, paired, session
from run import source_receipt

ARMS = ("before", "after", "a", "b")


def results(series, failures, admitted, blocks):
    out = {}
    for case, proof in admitted.items():
        modes = ("native", "spark-off", "spark-on")
        for mode in modes:
            label = f"{case}/{mode}"
            if case in failures:
                out[label] = {"status": "untimable", "reason": failures[case]}
                continue
            arms = series[case, mode]
            row = {"status": "ok", **paired(arms, blocks)}
            if mode != "native" and "native" in proof["final"]["outcomes"]:
                native = series[case, "native"]
                controls = {
                    "before": native["after"],
                    "after": arms["after"],
                    "a": native["a"],
                    "b": native["b"],
                }
                row["final_vs_native"] = paired(controls, blocks)
            out[label] = row
    return out


def run(args):
    cfg = cells.read(args.protocol)
    builds = {role: source_receipt(getattr(args, role)) for role in ("original", "final")}
    assert all(proof["source"] == cfg[role] for role, proof in builds.items())
    assert builds["original"]["overlays"] == builds["final"]["overlays"]
    gate = cells.read(args.proof / "receipt.json")
    assert gate["protocol_sha256"] == digest(args.protocol)
    assert all(proof["source"] == cfg[role] for role, proof in gate["releases"].items())
    assert gate["proof_sha256"] == digest(args.proof / "proof.jsonl")
    full_manifest = str(cells.FUNCTIONS.relative_to(BENCHES))
    with (args.proof / "proof.jsonl").open() as stream:
        proofs = [json.loads(line) for line in stream]
    selected = {p["id"]: p for p in proofs if p["manifest"] == full_manifest and p["time"]}
    schedule = cells.read(BENCHES / "functions/schedule.json")
    assert digest(cells.FUNCTIONS) == cfg["function_manifest_sha256"]
    assert digest(BENCHES / "functions/schedule.json") == cfg["function_schedule_sha256"]
    assert cells.read(args.inputs)["protocol_sha256"] == digest(args.protocol)
    blocks = cfg["blocks"]
    assert blocks == 9
    samples = schedule["samples_per_case"]
    if args.first:
        first = cells.read(args.first)
        baseline = cells.read(BENCHES / "reports/macos-baseline-1560-repeat.json")
        repeat_ids = {key.rsplit("/", 1)[0] for key in baseline}
        repeat_ids.update(
            key.rsplit("/", 1)[0]
            for key, row in first.items()
            if row.get("final_vs_native", {}).get("decision") == "slower"
        )
        selected = {case: proof for case, proof in selected.items() if case in repeat_ids}
        samples = cells.read(BENCHES / "reports/macos-baseline-1560-noise.json")["samples"]["functions"]
    series = defaultdict(lambda: defaultdict(list))
    failed = {}
    with session(args.protocol) as host, legacy_runner("functions/run.py") as runner:
        args.output.mkdir()
        deadline = time.monotonic() + cfg["function_session_seconds"]
        with archive(args.output / "samples.jsonl.gz") as stream:
            emit(
                stream,
                {
                    "kind": "session",
                    **host,
                    "builds": builds,
                    "samples": samples,
                    "proof_sha256": gate["proof_sha256"],
                    "inputs_sha256": digest(args.inputs),
                    "manifest_sha256": digest(cells.FUNCTIONS),
                    "schedule_sha256": digest(BENCHES / "functions/schedule.json"),
                    "first_sha256": digest(args.first) if args.first else None,
                },
            )
            for i in range(blocks):
                direction = 1 if i % 2 == 0 else -1
                groups = runner["shards"](sorted(selected), i % 3, schedule["shard_size"])
                for shard, group in enumerate(groups[::direction]):
                    for mode in schedule["main_orders"][i % 3][::direction]:
                        for arm in ARMS[::direction]:
                            ids = [case for case in group[::direction] if case not in failed]
                            if not ids:
                                continue
                            role = "original" if arm == "before" else "final"
                            binary = getattr(args, role) / "functions"
                            path = args.output / f"{i + 1:02}-{shard + 1:03}-{mode}-{arm}"
                            check_host()
                            result = cells.function_set(
                                binary, ids, mode, samples, path, deadline, schedule, runner
                            )
                            records = result["records"]
                            emit(
                                stream,
                                {
                                    "kind": "process",
                                    "block": i + 1,
                                    "shard": shard + 1,
                                    "configuration": mode,
                                    "arm": arm,
                                    "ids": ids,
                                    "status": result["status"],
                                    "records": records,
                                },
                                (
                                    (args.output, "SESSION"),
                                    (BENCHES, "BENCHES"),
                                    (Path.home(), "HOME_ROOT"),
                                ),
                            )
                            for case in ids:
                                cell = {"suite": "functions", "id": case, "configuration": mode}
                                try:
                                    complete, observed = cells.function_samples(
                                        "functions", records, cell, samples
                                    )
                                    proof = selected[case][role]
                                    expected = proof["outcomes"].get(mode, proof["projections"][mode])
                                    assert complete["types"] == expected["types"]
                                    assert all(r["output_rows"] == expected["rows"] for r in observed)
                                    value = cells.metric(cell, records, samples)
                                except (AssertionError, KeyError, ValueError):
                                    failed[case] = (
                                        f"block {i + 1}, {mode}, {arm}: incomplete samples or row/type mismatch"
                                    )
                                else:
                                    series[case, mode][arm].append(value)
                print(f"Function block {i + 1}/{blocks}, {len(failed)} incomplete cases", flush=True)
    cells.write(args.output / "comparisons.json", results(series, failed, selected, blocks))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("protocol", "original", "final", "proof", "output"):
        parser.add_argument(name, type=lambda p: Path(p).resolve())
    parser.add_argument("--inputs", required=True, type=lambda p: Path(p).resolve())
    parser.add_argument("--first", type=lambda p: Path(p).resolve())
    run(parser.parse_args())
