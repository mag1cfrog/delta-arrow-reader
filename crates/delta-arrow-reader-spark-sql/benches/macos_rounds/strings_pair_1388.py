"""Compare the two frozen SF1 string statements on native macOS."""

import argparse
import gzip
import json
from pathlib import Path
from statistics import median
import sys
import time
from unittest.mock import patch

sys.dont_write_bytecode = True
sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "macos_baseline"))
from build import digest, git
import cells
from native import BENCHES, REPO, archive, bounded_timeout, call, emit, legacy_runner, safe_record, session
import run as baseline

MODES = cells.CONFIGURATIONS["strings"]
SHAPES = ("concat_only", "string_functions")


def check_run(binary, args, output, deadline, limit):
    status, rows = call(binary, args, output, bounded_timeout(deadline, limit))
    assert status == "ok" and len(rows) == 1, status
    return rows[0]


def preflight(args, protocol, releases, resources, source_io_equal):
    args.output.mkdir()
    deadline = time.monotonic() + protocol["preflight_seconds"]
    limit = protocol["preflight_process_seconds"]
    snapshot = resources["snapshot"]
    exports = {}
    for arm, directory in (("staging", args.binaries), ("candidate", args.candidate)):
        binary = directory / "execution"
        exports[arm] = {}
        for shape in SHAPES:
            results = {}
            for mode in MODES:
                folder = args.output / arm / shape / mode
                result = check_run(binary, [*cells.PREFIX["strings"], "preflight", snapshot, folder,
                                            mode, shape], folder, deadline, limit)
                assert (result["id"], result["configuration"]) == (shape, mode)
                assert result["rows"] == protocol["expected_rows"]
                assert result["source_io"]["counters_complete"]
                result["ipc_sha256"] = digest(Path(result["ipc_path"]))
                results[mode] = result
            exports[arm][shape] = results

    comparisons = {}
    for shape in SHAPES:
        old, new = (exports[arm][shape] for arm in ("staging", "candidate"))
        partners = [(f"staging-{mode}", old["native"], old[mode]) for mode in MODES[1:]]
        partners += [(f"candidate-{mode}", new["native"], new[mode]) for mode in MODES[1:]]
        partners += [(f"cross-{mode}", old[mode], new[mode]) for mode in MODES]
        comparisons[shape] = {}
        for name, left, right in partners:
            for key in ("arrow_types", "sql_schema", "output_partitions"):
                assert left[key] == right[key], (shape, name, key)
            source_io_equal(right["source_io"], left["source_io"])
            proof = check_run(args.candidate / "execution", ["compare", left["ipc_path"], right["ipc_path"]],
                              args.output / "compare" / shape / name, deadline, limit)
            assert proof["equal"] and proof["rows_compared"] == protocol["expected_rows"]
            comparisons[shape][name] = proof
        print(f"{shape}: seven exact comparisons", flush=True)

    record = {
        "protocol_sha256": digest(args.protocol),
        "fixture_proof_sha256": digest(args.fixture / "fixture-proof.json"),
        "releases": releases,
        "exports": exports,
        "comparisons": comparisons,
    }
    cells.write(args.output / "proof.json", safe_record(record, baseline.roots(args)))


def native_gaps(samples, timing):
    blocks = {}
    with gzip.open(samples, "rt") as stream:
        header = json.loads(next(stream))
        for line in stream:
            row = json.loads(line)
            if row["status"] == "ok":
                key = row["cell"]["id"], row["cell"]["configuration"], row["arm"]
                values = blocks.setdefault(key, {})
                assert row["block"] not in values
                values[row["block"]] = cells.metric(row["cell"], row["records"], row["samples_per_process"])
    result = {}
    for shape in SHAPES:
        ref = timing[f"{shape}/native"]
        if ref["status"] != "ok":
            continue
        for mode in MODES[1:]:
            key = f"{shape}/{mode}"
            if timing[key]["status"] != "ok":
                continue
            arms = {}
            for arm in ("before", "after"):
                native = blocks[shape, "native", arm]
                spark = blocks[shape, mode, arm]
                assert set(native) == set(spark) == set(range(1, header["blocks"] + 1))
                arms[arm] = {
                    "native": median(native.values()),
                    "spark": median(spark.values()),
                    "gap": median(spark[block] - native[block] for block in native),
                    "floor": ref["floor"],
                }
            result[key] = arms
    return result


def measure(args, protocol, releases, resources, source_io_equal):
    proof = cells.read(args.proof)
    assert proof["protocol_sha256"] == digest(args.protocol) and proof["releases"] == releases
    assert proof["fixture_proof_sha256"] == digest(args.fixture / "fixture-proof.json")
    base_metric = cells.metric

    def guarded_metric(cell, records, count):
        value = base_metric(cell, records, count)
        expected = proof["exports"]["staging"][cell["id"]][cell["configuration"]]["source_io"]
        for sample in records[0]["samples"]:
            source_io_equal(sample["source_io"], expected)
        return value

    cases = [
        {"suite": "strings", "id": shape, "configuration": mode, "label": f"{shape}/{mode}",
         "expected_rows": protocol["expected_rows"], "process_timeout_seconds": protocol["process_seconds"]}
        for shape in SHAPES for mode in MODES
    ]
    raw = args.output / "samples.jsonl.gz"
    with session(args.protocol) as binding:
        args.output.mkdir()
        with archive(raw) as stream:
            emit(stream, {"kind": "session", **binding, "releases": releases, "cases": cases,
                          "blocks": protocol["blocks"], "samples": protocol["samples"],
                          "proof_sha256": digest(args.proof)}, baseline.roots(args))
            with patch.object(cells, "metric", guarded_metric):
                timing = baseline.trial(cases, args, protocol, {"strings": protocol["samples"]},
                                        stream, resources, "strings")
    cells.write(args.output / "comparisons.json", {"cells": timing, "native_gaps": native_gaps(raw, timing)})


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="action", required=True)
    for action, extra in (("preflight", ()), ("measure", ("proof",))):
        p = commands.add_parser(action)
        for key in ("protocol", "binaries", "candidate", "fixture", *extra, "output"):
            p.add_argument(key, type=lambda value: Path(value).resolve())
    args = parser.parse_args()
    args.needs_planning = False
    args.nullif_eligible = args.range_eligible = args.stock_cli = None
    assert not args.output.is_relative_to(REPO)
    assert git(REPO, "show", f"HEAD:{args.protocol.relative_to(REPO)}") == args.protocol.read_text().strip()
    protocol = cells.read(args.protocol)
    assert protocol["blocks"] == 9 and protocol["samples"] == 9
    schedule = BENCHES / "reports" / "macos-baseline-1560-noise.json"
    assert digest(schedule) == protocol["schedule_sha256"] and cells.read(schedule)["samples"]["strings"] == 9
    assert digest(BENCHES / "strings" / "queries.json") == protocol["query_sha256"]
    assert digest(BENCHES / "strings" / "schedule.json") == protocol["runner_schedule_sha256"]
    assert digest(args.fixture / "fixture-proof.json") == protocol["fixture_proof_sha256"]
    releases = {arm: baseline.source_receipt(directory) for arm, directory in
                (("staging", args.binaries), ("candidate", args.candidate))}
    assert all(receipt["source"] == protocol[arm] and set(receipt["binaries"]) == {"execution"}
               for arm, receipt in releases.items())
    assert releases["staging"]["overlays"] == releases["candidate"]["overlays"]
    resources = baseline.resources(args)
    with legacy_runner("execution/run.py") as old:
        action = preflight if args.action == "preflight" else measure
        action(args, protocol, releases, resources, old["require_same_source_io"])


if __name__ == "__main__":
    main()
