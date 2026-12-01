"""Compare a selected historical change using the closing measurements and controls."""

import argparse
from collections import defaultdict
from pathlib import Path
import sys
import time
from tempfile import TemporaryDirectory

sys.dont_write_bytecode = True
from function_proof import observe
from native import legacy_runner
from statements import ARMS, BENCHES, PHASES, archive, cells, check_host, digest, emit, paired
from statements import planning_check, session, source_receipt


def specs(protocol):
    for group in protocol["groups"]:
        for case in group["ids"]:
            for mode in group["modes"]:
                yield {
                    **{k: v for k, v in group.items() if k not in ("ids", "modes")},
                    "id": case,
                    "configuration": mode,
                    "label": f"{group['suite']}/{case}/{mode}",
                }


def preflight(args, cfg, releases):
    args.output.mkdir()
    deadline = time.monotonic() + cfg["preflight_seconds"]
    functions = {}
    excluded = {}
    proof_builds = {}
    for role, directory in (("original", args.original_proof), ("final", args.final_proof)):
        receipt = cells.read(directory / "receipt.json")
        assert receipt["source"] == cfg[role]
        assert receipt["binaries"] == {"functions": digest(directory / "functions")}
        proof_builds[role] = receipt
    selections = list(specs(cfg))
    for item in selections:
        if item["suite"] != "functions" or item["id"] in functions:
            continue
        manifest = BENCHES / item["function_manifest"]
        case = next(r for r in cells.read(manifest)["functions"] if r["id"] == item["id"])
        with TemporaryDirectory(dir=args.output) as temporary, legacy_runner("functions/run.py") as runner:
            observed = {}
            for role, directory in (("original", args.original_proof), ("final", args.final_proof)):
                observed[role] = observe(directory / "functions", case, manifest, Path(temporary) / role,
                                         deadline, runner)
            functions[item["id"]] = observed
            left, right = (observed[k] for k in ("original", "final"))
            if (not left["outcomes"] or left["outcomes"] != right["outcomes"]
                    or left.get("projections") != right.get("projections")
                    or any(v["status"] != "ok" for v in left["outcomes"].values())
                    or any(p["eligibility"]["status"] not in ("eligible", "same_verified") for p in (left, right))):
                for cell in selections:
                    if cell["id"] == case["id"]:
                        excluded[cell["label"]] = "Full-output, type or eligibility preflight failed."
    planning = [r for r in selections if r["suite"] == "planning_attribution"]
    results = {}
    if planning:
        fixture = args.output / "planning-delta"
        cells.prepare_planning(args.original_planning, fixture)
        results, errors = planning_check(args, planning,
            {"original": args.original_planning, "final": args.final_planning}, fixture, deadline)
        excluded.update(errors)
    cells.write(args.output / "proof.json", {"builds": releases, "row_export_builds": proof_builds,
                "protocol_sha256": digest(args.protocol), "functions": functions,
                "planning": results, "excluded": excluded})


def measure(args, cfg, releases):
    proof = cells.read(args.proof / "proof.json")
    assert proof["protocol_sha256"] == digest(args.protocol) and proof["builds"] == releases
    selections = list(specs(cfg))
    assert len(selections) == len({item["label"] for item in selections})
    failed = dict(proof["excluded"])
    values = defaultdict(lambda: defaultdict(list))
    paths = ((args.output, "SESSION"), (BENCHES, "BENCHES"), (Path.home(), "LOCAL_ROOT"))
    data = {"planning_delta": args.proof / "planning-delta"}
    with session(args.protocol) as host:
        args.output.mkdir()
        deadline = time.monotonic() + cfg["session_seconds"]
        with archive(args.output / "samples.jsonl.gz") as stream:
            emit(stream, {"kind": "session", **host, "builds": releases,
                          "proof_sha256": digest(args.proof / "proof.json"),
                          "protocol_sha256": digest(args.protocol)})
            for block in range(1, 10):
                direction = 1 if block % 2 else -1
                for i, cell in enumerate(selections[::direction]):
                    label, suite, count = (cell[k] for k in ("label", "suite", "samples"))
                    if label in failed:
                        continue
                    for arm in ARMS[::direction]:
                        role = "original" if arm == "before" else "final"
                        check_host()
                        if time.monotonic() >= deadline:
                            failed[label] = "Session time bound reached."
                            break
                        status, rows = cells.process(getattr(args, role), cell, count,
                            args.output / f"{block:02}-{i:03}-{arm}", data, deadline, block)
                        emit(stream, {"kind": "process", "block": block, "arm": arm, "cell": cell,
                                      "status": status, "records": rows}, paths)
                        if status != "ok":
                            failed[label] = f"block {block} {arm} {status}"
                            break
                        try:
                            if suite == "functions":
                                complete, samples = cells.function_samples(suite, rows, cell, count)
                                observed = proof["functions"][cell["id"]][role]
                                mode = cell["configuration"]
                                expected = observed["outcomes"].get(mode, observed["projections"][mode])
                                assert complete["types"] == expected["types"]
                                assert all(s["output_rows"] == expected["rows"] for s in samples)
                            for metric in PHASES if suite == "planning_attribution" else ("primary",):
                                spec = cell if metric == "primary" else {**cell, "metric": metric}
                                values[label, metric][arm].append(cells.metric(spec, rows, count))
                        except (KeyError, AssertionError, ValueError):
                            failed[label] = f"block {block} {arm} invalid samples or executed schema"
                            break
                print(f"Isolation block {block}/9, {len(failed)} incomplete cells", flush=True)
    summary = {f"{label}/{metric}": {**paired(arms, 9), "arms": arms}
               for (label, metric), arms in values.items() if label not in failed}
    cells.write(args.output / "comparisons.json", {"measurements": summary, "excluded": failed})


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("action", choices=("preflight", "measure"))
    for arg in ("protocol", "original", "final", "output"):
        cli.add_argument(arg, type=lambda p: Path(p).resolve())
    for arg in ("proof", "original-proof", "final-proof", "original-planning", "final-planning"):
        cli.add_argument("--" + arg, type=lambda p: Path(p).resolve())
    args = cli.parse_args()
    cfg = cells.read(args.protocol)
    builds = {role: source_receipt(getattr(args, role)) for role in ("original", "final")}
    assert all(builds[role]["source"] == cfg[role] for role in builds)
    assert cfg["blocks"] == 9
    for file, checksum in cfg["inputs"].items():
        assert digest(BENCHES / file) == checksum
    if args.action == "preflight":
        for role in ("original", "final"):
            planning = getattr(args, role + "_planning")
            if planning is not None:
                assert source_receipt(planning)["source"] == cfg[role]
        preflight(args, cfg, builds)
    else:
        measure(args, cfg, builds)
