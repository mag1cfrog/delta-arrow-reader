"""Compare complete typed outputs from the two function drivers before timing."""

import argparse
import json
from itertools import zip_longest
from pathlib import Path
import runpy
import sys
from tempfile import TemporaryDirectory
import time
from unittest.mock import patch

sys.dont_write_bytecode = True
HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent / "macos_baseline"))
import build
import cells
from native import BENCHES, bounded_timeout, call, legacy_runner, safe_record


def build_proof(args):
    original = build.overlay
    instrument = runpy.run_path(str(BENCHES / "window_aggregates_1408/instrument.py"))

    def add_exports(workspace, targets):
        files = original(workspace, targets)
        driver = workspace / "benches/functions.rs"
        files[driver] = instrument["driver"](files[driver], False)
        return files

    with patch.object(build, "overlay", add_exports):
        build.build(args.source, args.worktree, args.target, args.output, ("functions",))
    path = args.output / "receipt.json"
    receipt = cells.read(path)
    receipt["proof_adapter_sha256"] = build.digest(Path(__file__))
    receipt["row_export_adapter_sha256"] = build.digest(BENCHES / "window_aggregates_1408/instrument.py")
    cells.write(path, receipt)


def observe(binary, case, manifest, work, deadline, runner):
    if case["exclusion"]:
        return {"eligibility": runner["eligibility"](case, {}), "outcomes": {}}
    plans = work / "plans"
    status, records = call(
        binary, ["preflight", manifest, case["id"], plans], work, bounded_timeout(deadline, 300)
    )
    if status != "ok" or len(records) != 1:
        return {"eligibility": {"status": "setup_failure", "reason": status}, "outcomes": {}}
    (record,) = records
    outcomes = {}
    for row in record["results"]:
        mode = row["configuration"]
        if row["status"] == "ok":
            rows = plans / f"{mode}.rows.json"
            outcomes[mode] = {
                "status": "ok",
                "rows": row["rows"],
                "types": row["types"],
                "input_rows": row["source_guard_rows"],
                "rows_sha256": build.digest(rows),
            }
        else:
            outcomes[mode] = {"status": row["status"], "error": row["error"]}
    eligible = runner["eligibility"](case, {**record, "status": "ok"})
    return {
        "eligibility": eligible,
        "outcomes": outcomes,
        "projections": {r["configuration"]: r for r in record["baselines"]},
    }


def compare(args):
    protocol = cells.read(args.protocol)
    args.output.mkdir()
    releases = {}
    for role in ("original", "final"):
        directory = getattr(args, role)
        receipt = cells.read(directory / "receipt.json")
        assert receipt["source"] == protocol[role]
        assert receipt["binaries"] == {"functions": build.digest(directory / "functions")}
        assert receipt["proof_adapter_sha256"] == build.digest(Path(__file__))
        releases[role] = receipt
    historical = cells.read(BENCHES / "macos_baseline/baseline-cells.json")["cells"]
    manifests = [cells.FUNCTIONS] + sorted(
        {BENCHES / r["function_manifest"] for r in historical if "function_manifest" in r}
    )
    deadline = time.monotonic() + protocol["function_preflight_seconds"]
    paths = ((args.output, "PREFLIGHT"), (BENCHES, "BENCHES"), (Path.home(), "HOME_ROOT"))
    counts = {}
    reference = cells.read(BENCHES / "functions/native-registry.json")
    fixture = None
    for role in releases:
        binary = getattr(args, role) / "functions"
        for command in ("registry", "fixture"):
            result, rows = call(
                binary, [command], args.output / role / command, bounded_timeout(deadline, 300)
            )
            assert result == "ok" and len(rows) == 1
            (row,) = rows
            if command == "registry":
                assert row == reference, f"{role}: native registry differs"
            else:
                assert row["rows"] == 1_000_000
                assert all(
                    c["nulls"] == (0 if c["name"] in ("id", "grp", "high_key") else 62500)
                    for c in row["columns"]
                )
                if fixture is not None:
                    assert row == fixture, "function fixture differs between builds"
                fixture = row
    with legacy_runner("functions/run.py") as runner, (args.output / "proof.jsonl").open("x") as stream:
        runner["self_check"]()
        for manifest in manifests:
            cases = cells.read(manifest)["functions"]
            if manifest == cells.FUNCTIONS:
                assert len(cases) == 633
            else:
                required = {
                    r["id"]
                    for r in historical
                    if r.get("function_manifest") == str(manifest.relative_to(BENCHES))
                }
                cases = [c for c in cases if c["id"] in required]
                assert {c["id"] for c in cases} == required
            for index, case in enumerate(cases, 1):
                with TemporaryDirectory(dir=args.output) as temp:
                    observations = {}
                    for role in releases:
                        binary = getattr(args, role) / "functions"
                        work = Path(temp) / role
                        observations[role] = safe_record(
                            observe(binary, case, manifest, work, deadline, runner),
                            ((work, "CASE"), *paths),
                        )
                    old, new = (observations[role] for role in releases)
                    equal = old["outcomes"] == new["outcomes"] and old.get("projections") == new.get(
                        "projections"
                    )
                    admitted = (
                        equal
                        and all(
                            x["eligibility"]["status"] in ("eligible", "same_verified") for x in (old, new)
                        )
                        and any(x["eligibility"]["status"] == "eligible" for x in (old, new))
                    )
                    entry = {
                        "id": case["id"],
                        "manifest": str(manifest.relative_to(BENCHES)),
                        "equal": equal,
                        "time": admitted,
                        **observations,
                    }
                    if not equal:
                        examples = {}
                        for mode in old["outcomes"].keys() & new["outcomes"].keys():
                            first, last = (v["outcomes"][mode] for v in (old, new))
                            if first.get("rows_sha256") != last.get("rows_sha256") and all(
                                "rows_sha256" in v for v in (first, last)
                            ):
                                arrays = [
                                    cells.read(Path(temp) / role / "plans" / f"{mode}.rows.json")
                                    for role in releases
                                ]
                                for rank, (left, right) in enumerate(zip_longest(*arrays)):
                                    if left != right:
                                        examples[mode] = {
                                            "sorted_rank": rank,
                                            "original": left,
                                            "final": right,
                                        }
                                        break
                        entry["first_differences"] = examples
                    stream.write(json.dumps(safe_record(entry, paths), separators=(",", ":")) + "\n")
                    stream.flush()
                    state = "different" if not equal else "timed" if admitted else "excluded"
                    counts[state] = counts.get(state, 0) + 1
                if index % 25 == 0 or index == len(cases):
                    print(manifest.parent.name, index, len(cases), counts, flush=True)
    cells.write(
        args.output / "receipt.json",
        {
            "releases": releases,
            "counts": counts,
            "fixture": fixture,
            "proof_sha256": build.digest(args.output / "proof.jsonl"),
            "schedule_sha256": build.digest(BENCHES / "functions/schedule.json"),
            "protocol_sha256": build.digest(args.protocol),
        },
    )


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="operation", required=True)
    builder = commands.add_parser("build")
    builder.add_argument("source")
    for name in ("worktree", "target", "output"):
        builder.add_argument(name, type=lambda p: Path(p).resolve())
    check = commands.add_parser("compare")
    for name in ("protocol", "original", "final", "output"):
        check.add_argument(name, type=lambda p: Path(p).resolve())
    args = parser.parse_args()
    (build_proof if args.operation == "build" else compare)(args)
