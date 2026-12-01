"""Run the frozen function sets after checking full outputs on both Linux releases."""

import argparse
from collections import defaultdict
import gzip
import json
from pathlib import Path
import tempfile
import time

from cells_linux import frozen, read_json
from function_results import original, proof_for_case
from linux_session import BENCHES, SCHEDULE, capture_interrupted_samples, invoke, session
from native import paired, safe_record
from paired_cells import check_receipt
from verify_sf1 import sha256


def selected_cases(spec):
    for selection in spec["function_manifests"]:
        path = BENCHES / selection["path"]
        assert sha256(path) == selection["sha256"]
        entries = read_json(path)["functions"]
        wanted = selection["ids"]
        if wanted != "all":
            entries = [c for c in entries if c["id"] in wanted]
            assert {c["id"] for c in entries} == set(wanted)
        assert len(entries) == selection["count"]
        yield path, sorted(entries, key=lambda case: case["id"] != "scalar.array.shuffle")


def emit(stream, row):
    stream.write(json.dumps(row, separators=(",", ":")) + "\n")
    stream.flush()


def proof(args, spec):
    with session(args.protocol), gzip.open(args.output / "proof.jsonl.gz", "xt") as raw:
        start = time.monotonic()
        for path, cases in selected_cases(spec):
            for case in cases:
                if time.monotonic() - start >= spec["preflight_seconds"]:
                    row = {"manifest": str(path.relative_to(BENCHES)), "id": case["id"],
                           "time": False, "reason": "bounded preflight exhausted"}
                else:
                    row = proof_for_case(args.before / "functions_proof", args.after / "functions_proof",
                                         case, path, args.output)
                emit(raw, safe_record(row, ((args.output, "PROOF"), (BENCHES, "BENCHES"), (Path.home(), "HOME_ROOT"))))


def measure(args, spec):
    with gzip.open(args.proof, "rt") as stream:
        proof_rows = {(r["manifest"], r["id"]): r for line in stream if (r := json.loads(line))}
    samples = spec["retained_samples"]
    blocks = spec["blocks"]
    assert blocks >= 9 and 3 <= samples <= 9
    roles = {"before": args.before, "after": args.after, "a": args.after, "b": args.after}
    series, failures = defaultdict(lambda: defaultdict(list)), {}
    with session(args.protocol) as host, gzip.open(args.output / "samples.jsonl.gz", "xt") as raw:
        emit(raw, {"host": host, "protocol_sha256": sha256(args.protocol), "proof_sha256": sha256(args.proof),
                   "binaries": {name: sha256(p / "functions") for name, p in roles.items()}})
        deadline = time.monotonic() + spec["timing_seconds"]
        for block in range(blocks):
            direction = 1 if block % 2 == 0 else -1
            for path, cases in selected_cases(spec):
                manifest = str(path.relative_to(BENCHES))
                eligible = sorted(c["id"] for c in cases if proof_rows[manifest, c["id"]]["time"])
                groups = original["shards"](eligible, block % 3, SCHEDULE["shard_size"])
                for group in groups[::direction]:
                    for mode in SCHEDULE["main_orders"][block % 3][::direction]:
                        for arm in list(roles)[::direction]:
                            ids = [name for name in group[::direction] if (manifest, name) not in failures]
                            if not ids:
                                continue
                            if time.monotonic() >= deadline:
                                raise TimeoutError("function session bound reached")
                            label = {"manifest": manifest, "block": block + 1, "configuration": mode,
                                     "arm": arm, "ids": ids}
                            def partial(binary, rows, peak):
                                emit(raw, {**label, "status": "interrupted", "records": rows,
                                           "process_peak_rss_bytes": peak})
                            with tempfile.TemporaryDirectory(dir=args.output) as temp:
                                selection = Path(temp) / "ids.json"
                                selection.write_text(json.dumps(ids))
                                with capture_interrupted_samples(partial):
                                    status, rows, peak, _ = invoke(roles[arm] / "functions",
                                        ["--macos-samples", samples, "measure-set", path, selection, mode],
                                        min(SCHEDULE["process_timeout_seconds"], deadline - time.monotonic()))
                            emit(raw, {**label, "status": status, "records": safe_record(rows, ((BENCHES, "BENCHES"),
                                       (Path.home(), "HOME_ROOT"))), "process_peak_rss_bytes": peak})
                            for name in ids:
                                cell = {"suite": "functions", "id": name, "configuration": mode}
                                try:
                                    final, retained = frozen.function_samples("functions", rows, cell, samples)
                                    outputs = proof_rows[manifest, name]["before" if arm == "before" else "after"]
                                    expected = outputs["outcomes"].get(mode) or outputs["projections"][mode]
                                    assert final["types"] == expected["types"]
                                    assert all(s["output_rows"] == expected["rows"] for s in retained)
                                    value = frozen.metric(cell, rows, samples)
                                except (AssertionError, KeyError, ValueError):
                                    failure = next((r.get("status") for r in rows if r.get("id") == name
                                                    and r.get("status") not in (None, "ok")), None)
                                    failures[manifest, name] = f"block {block + 1}, {mode}, {arm}: {failure or status}; incomplete or mismatched samples"
                                else:
                                    series[manifest, name, mode][arm].append(value)
            print(f"function block {block + 1}/{blocks}", flush=True)
    with gzip.open(args.output / "cells.jsonl.gz", "xt") as out:
        for (manifest, name), record in proof_rows.items():
            for mode in ("native", "spark-off", "spark-on"):
                key = manifest, name, mode
                if not record["time"] or (manifest, name) in failures:
                    decision = {"status": "untimed", "reason": failures.get((manifest, name), "see typed preflight")}
                else:
                    decision = {"status": "ok", **paired(series[key], blocks)}
                    if mode != "native" and (manifest, name, "native") in series and "native" in record["after"]["outcomes"]:
                        native = series[manifest, name, "native"]
                        decision["against_native_at_after"] = paired({"before": native["after"],
                            "after": series[key]["after"], "a": native["a"], "b": native["b"]}, blocks)
                emit(out, {"manifest": manifest, "id": name, "configuration": mode, **decision})


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("command", choices=("proof", "measure"))
    for name in ("protocol", "before", "after", "output"):
        cli.add_argument(name, type=lambda p: Path(p).resolve())
    cli.add_argument("--proof", type=Path)
    args = cli.parse_args()
    spec = read_json(args.protocol)
    for role in ("before", "after"):
        check_receipt(getattr(args, role), spec[role])
    if args.command == "measure" and args.proof is None:
        cli.error("measurement needs the complete preflight receipt")
    args.output.mkdir(parents=True, exist_ok=False)
    (measure if args.command == "measure" else proof)(args, spec)
