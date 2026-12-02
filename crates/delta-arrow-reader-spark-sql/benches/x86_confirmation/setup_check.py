"""Exercise the frozen function, SF1, planning, NULLIF, RANGE and CLI entry points."""

import argparse
from contextlib import ExitStack
import gzip
import json
from pathlib import Path
import runpy
import tempfile

from cells_linux import frozen, prepare_delta, read_json, run_cell
from function_results import proof_self_check
from linux_session import BENCHES, capture_samples, invoke, session
from verify_sf1 import sha256, verify

NULLIF_CELL = "nullif-columns-sparse-8192"
AFTER = "ced1c29dbd34b939aca7456ec2a6a432b7507357"


def checked(binary, args, **kwargs):
    status, rows, _, _ = invoke(binary, args, 300, **kwargs)
    if status != "ok":
        raise RuntimeError(f"{binary.name} {args[0]}: {status}")
    return rows


def check_functions(release, spec, out):
    manifest = BENCHES / spec.get("function_manifest", "functions/manifest.json")
    row, = checked(release / "functions", ["preflight", manifest, spec["id"], out])
    required = {"spark-off", "spark-on"}
    definition, = [r for r in read_json(manifest)["functions"] if r["id"] == spec["id"]]
    if definition["native_sql"]:
        required.add("native")
    assert {r["configuration"] for r in row["results"] if r["status"] == "ok"} == required
    for result in row["results"]:
        assert result["source_guard_rows"] == 1_000_000
        if result["configuration"] != "native" and "native" in required:
            assert result["comparison"]["equal"]
    return next(r for r in row["results"] if r["configuration"] == spec["configuration"])


def check_sf1(release, spec, scratch, snapshot):
    prefix = frozen.PREFIX[spec["suite"]]
    paths = []
    modes = ["spark-off", "spark-on"] if spec["id"] == "interval_day_time" else ["native", "spark-off", "spark-on"]
    for mode in modes:
        work = scratch / mode
        work.mkdir(parents=True)
        record, = checked(release / "execution", [*prefix, "preflight", snapshot, work, mode, spec["id"]])
        assert record["rows"] == spec["expected_rows"] and record["source_io"]["counters_complete"]
        if paths:
            assert (record["arrow_types"], record["sql_schema"]) == schema
            comparison, = checked(release / "execution", ["compare", paths[0], record["ipc_path"]])
            assert comparison["rows_compared"] == spec["expected_rows"]
        else:
            schema = record["arrow_types"], record["sql_schema"]
        paths.append(record["ipc_path"])


def check_nullif(release, case, directory):
    records = checked(release / "nullif_620", ["preflight", "nullif", directory, 1, "-", case])
    assert {r["configuration"] for r in records} == {"native", "spark-off", "spark-on"}
    for record in records:
        assert record["id"] == case and record["formula_match"] and record["rows"] == 262144
        assert record["executed_types"] == records[0]["executed_types"]
        equal, = checked(release / "nullif_620", ["compare", records[0]["ipc_path"], record["ipc_path"]])
        assert equal["equal"]


def check_range(release, work):
    binary = release / "pending_range_isolated"
    manifest = read_json(BENCHES / "pending_range_1099/manifest.json")
    manifest["shapes"] = [next(r for r in manifest["shapes"] if r["id"] == "constant")]
    manifest["row_counts"] = manifest["row_counts"][:1]
    manifest["batch_sizes"] = manifest["batch_sizes"][1:2]
    selected = work / "range.json"
    selected.write_text(json.dumps(manifest))
    rows = checked(binary, ["trace", selected])
    groups = {}
    for r in rows:
        name, mode = r["id"].rsplit(":", 1)
        assert r["observation"]["error"] is None
        groups.setdefault(name, {})[mode] = r["observation"]
    assert groups and all(g["native"] == g["spark-off"] == g["spark-on"] for g in groups.values())
    controls = checked(binary, ["ordinary-trace", BENCHES / "pending_range_1099_isolated/native-controls.json"])
    assert len(controls) == 3 and all(c["configuration"] == "native" for c in controls)


def check_reduced(release, work):
    case = read_json(BENCHES / "functions_1406/manifest.json")["functions"][0]["id"]
    args = ["preflight", str(BENCHES / "functions/manifest.json"), case, str(work / "reduced")]
    row, = checked(release / "functions_1406_driver", ["preflight"],
                   settings={"DAR_1406_ARGS": json.dumps(args), "DAR_1406_INPUT": "reference"})
    assert row["id"] == case and len(row["results"]) >= 2


def check_cli(binary, work, snapshot):
    driver = runpy.run_path(str(BENCHES / "footprint/native.py"))
    driver["MANIFEST"]["snapshot"] = str(snapshot)
    case, = [row for row in driver["MANIFEST"]["cases"] if row["id"] == "trivial"]
    inputs, output = work / "cli-inputs", work / "cli.json"
    driver["write_query_inputs"](inputs)
    command = driver["command"](binary, case, inputs, output)
    assert command[:2] == ["taskset", "-c"] and Path(command[3]) == binary
    checked(binary, command[4:])
    values = read_json(output)
    assert values["rows"] == [["1"]] and values["completion"] == "complete"


def cases():
    noise = read_json(BENCHES / "macos_baseline/protocol.json")["noise_cells"]
    yield from noise
    for suite, name in (("execution", "projection_five"), ("casts-date", "cast_date"),
                        ("planning", "paired/projection"), ("regression_windows_1512", "window.window.regr_count"),
                        ("nullif_620_recheck", "nullif-columns-sparse-8192")):
        spec = {"label": suite, "suite": suite, "id": name, "configuration": "spark-off"}
        if suite in frozen.PREFIX:
            spec["expected_rows"] = 6_001_215
        yield spec


def run(args):
    proof = read_json(args.release / "receipt.json")
    assert proof["source"] == AFTER
    assert all(sha256(args.release / n) == h for n, h in proof["binaries"].items())
    proof_receipt = read_json(args.proof / "receipt.json")
    proof_binary = args.proof / "functions_proof"
    assert proof_receipt["source"] == AFTER and proof_receipt["binaries"]["functions_proof"] == sha256(proof_binary)
    fixture = verify(args.base, args.snapshot)
    args.output.mkdir(parents=True, exist_ok=False)
    protocol = Path(__file__).with_name("setup-protocol.md")
    with ExitStack() as stack:
        host = stack.enter_context(session(protocol))
        archive = stack.enter_context(gzip.open(args.output / "checks.jsonl.gz", "xt"))
        def record(**row):
            archive.write(json.dumps(row, separators=(",", ":")) + "\n")
            archive.flush()

        record(host=host, fixture=fixture, source=AFTER, drivers=proof["binaries"])
        with tempfile.TemporaryDirectory(dir=args.output) as temp:
            work = Path(temp)
            from native import safe_record
            current = {"label": "preflight"}
            def retain_samples(binary, status, records, peak):
                timed = any(any(k in row for k in ("sample", "samples", "total_ns", "samples_ns")) for row in records)
                if timed or status != "ok":
                    record(**current, binary=binary, status=status, process_peak_rss_bytes=peak,
                           records=safe_record(records, ((work, "WORK"), (args.snapshot, "SNAPSHOT"), (BENCHES, "BENCHES"))))
            stack.enter_context(capture_samples(retain_samples))
            record(label="typed-function-export", result=proof_self_check(proof_binary, work))
            print("typed-function-export passed", flush=True)
            delta = work / "planning"
            prepare_delta(args.release / "planning", delta)
            eligible = work / "nullif.json"
            resources = {"snapshot": args.snapshot, "planning_delta": delta, "nullif_eligible": eligible}
            for spec in cases():
                suite, name, label = (spec[k] for k in ("suite", "id", "label"))
                current["label"] = label
                with tempfile.TemporaryDirectory(dir=work) as scratch:
                    path = Path(scratch)
                    expected = None
                    if suite in ("functions", "regression_windows_1512"):
                        expected = check_functions(args.release, spec, path / "proof")
                    elif suite in frozen.PREFIX:
                        check_sf1(args.release, spec, path, args.snapshot)
                    elif suite.startswith("planning"):
                        rows = checked(args.release / "planning", ["preflight", delta, name])
                        assert len(rows) == 4 and all(r["matches"] and not r["extra_delta_io"] for r in rows)
                    elif suite.startswith("nullif_620"):
                        check_nullif(args.release, name, path / "ipc")
                        eligible.write_text('{"excluded":[]}\n')
                    receipt, cost = run_cell(args.release, spec, 3, path / "timed", resources, 1)
                    assert receipt["status"] == "ok" and cost is not None
                    if expected is not None:
                        observed, samples = frozen.function_samples(suite, receipt["records"], spec, 3)
                        assert expected["types"] == observed["types"]
                        assert all(r["output_rows"] == expected["rows"] for r in samples)
                    record(label=label, cell=spec, passed=True)
                    print(label, "passed", flush=True)
            for label, check in (("range", lambda: check_range(args.release, work)),
                                 ("reduced", lambda: check_reduced(args.release, work)),
                                 ("cli", lambda: check_cli(args.cli, work, args.snapshot))):
                current["label"] = label
                check()
                record(label=label, passed=True)
                print(label, "passed", flush=True)
        (args.output / "nullif-eligible.json").write_text(json.dumps({"excluded": [], "verified_ids": [NULLIF_CELL]}) + "\n")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("release", "proof", "base", "snapshot", "cli", "output"):
        parser.add_argument(name, type=lambda p: Path(p).resolve())
    run(parser.parse_args())
