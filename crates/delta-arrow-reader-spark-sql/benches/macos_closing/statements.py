"""Verify and replay the statement manifest and native controls of #1560."""

import argparse
from collections import defaultdict
import gzip
import hashlib
import json
from pathlib import Path
import sys
import time
from types import SimpleNamespace

sys.dont_write_bytecode = True
HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent / "macos_rounds"))
import sf1
import cells
from build import digest
from native import BENCHES, archive, bounded_timeout, call, check_host, emit, legacy_runner, paired, session
from preflight import nullif
from run import resources, roots, source_receipt

MANIFEST = BENCHES / "macos_baseline/baseline-cells.json"
NOISE = BENCHES / "reports/macos-baseline-1560-noise.json"
ARMS = ("before", "after", "a", "b")
PHASES = ("logical_ns", "physical_ns", "total_ns")


def selections():
    specs = {}
    for row in cells.read(MANIFEST)["cells"]:
        for mode, name in (
            (row["configuration"], row["id"]),
            (row["reference"], row.get("reference_id", row["id"])),
        ):
            suite = row["suite"]
            label = f"{suite}/{name}/{mode}"
            spec = {key: row[key] for key in ("suite", "function_manifest", "expected_rows") if key in row}
            specs[label] = {**spec, "label": label, "configuration": mode, "id": name}
    return list(specs.values())


def planning_check(args, specs, releases, data, deadline):
    seen, failures = {}, {}
    for role, release in releases.items():
        for name in dict.fromkeys(s["id"] for s in specs):
            output = args.output / "planning" / role / name
            status, rows = call(
                release / "planning", ["preflight", data, name], output, bounded_timeout(deadline, 180)
            )
            modes = {r["configuration"]: r for r in rows if r.get("kind") == "equivalence"}
            if status != "ok" or set(modes) != set(cells.CONFIGURATIONS["planning"]):
                failures[name] = f"{role} planning preflight {status}, {len(modes)} modes"
                continue
            for mode, row in modes.items():
                if not row["matches"] or row["extra_delta_io"]:
                    failures[name] = f"{role}/{mode}: typed result or scan differs from native"
                result = row["result"]
                encoded = json.dumps(
                    [result["schema"], result["arrow_types"], result["rows"]],
                    sort_keys=True,
                    separators=(",", ":"),
                ).encode()
                seen[role, name, mode] = hashlib.sha256(encoded).hexdigest()
    evidence = {}
    for spec in specs:
        name, mode, label = (spec[k] for k in ("id", "configuration", "label"))
        values = {role: seen.get((role, name, mode)) for role in releases}
        if values["original"] != values["final"]:
            failures[name] = f"{mode}: complete planning result or executed schema differs across builds"
        evidence[label] = values
    return evidence, {s["label"]: failures[s["id"]] for s in specs if s["id"] in failures}


def preflight(args, cfg, builds, specs, releases):
    args.output.mkdir()
    deadline = time.monotonic() + cfg["statement_preflight_seconds"]
    data = resources(args)
    excluded = {}
    planning, errors = planning_check(
        args,
        [s for s in specs if s["suite"] == "planning_attribution"],
        releases,
        data["planning_delta"],
        deadline,
    )
    excluded.update(errors)
    selected = [r for r in specs if r["suite"] in cells.PREFIX]
    sf = SimpleNamespace(**vars(args))
    sf.output = args.output / "sf1"
    sf1.collect(sf, builds, selected, data["snapshot"])
    sfproof = cells.read(sf.output / "proof.json")
    excluded.update(sfproof["excluded"])
    nullif_sets = {}
    baseline_sets = {
        row["id"]: row
        for row in cells.read(BENCHES / "reports/macos-baseline-1560-nullif-eligibility.json")["sets"]
    }
    for role, path in releases.items():
        work = args.output / f"nullif-{role}"
        failures = nullif(path, work, None)
        receipt = cells.read(work / "eligibility.json")
        assert (
            len(receipt["sets"]) == 72
            and receipt["binary_sha256"] == builds[role]["binaries"]["nullif_620"]
        )
        nullif_sets[role] = receipt["sets"]
        for row in receipt["sets"]:
            if row != baseline_sets[row["id"]]:
                failures["nullif_620", row["id"]] = [
                    f"{role}: formula or decoded schema differs from #1560"
                ]
        for spec in specs:
            error = failures.get((spec["suite"], spec["id"]))
            if error:
                excluded[spec["label"]] = error
    with legacy_runner("nullif_620/run.py") as runner:
        runner["check_space"].__globals__["EVIDENCE"] = args.output / "nullif-comparison"
        nullif_rows = {}
        for role in releases:
            path = args.output / f"nullif-{role}" / "full.jsonl.gz"
            with gzip.open(path, "rt") as source:
                nullif_rows[role] = {
                    (r["id"], r["configuration"]): r
                    for line in source
                    if (r := json.loads(line)).get("kind") == "preflight"
                }
        for spec in (s for s in specs if s["suite"] == "nullif_620"):
            name, mode, label = (spec[k] for k in ("id", "configuration", "label"))
            left, right = (nullif_rows[role][name, mode] for role in releases)
            (args.output / "nullif-comparison" / name).mkdir(parents=True, exist_ok=True)
            proof = runner["compare"](
                args.binaries / "nullif_620",
                left["ipc_path"],
                right["ipc_path"],
                args.output / "nullif-comparison" / name / mode,
                deadline,
            )
            if not proof["equal"] or left["executed_types"] != right["executed_types"]:
                excluded[label] = "decoded NULLIF rows or executed types differ across builds"
    funcs = cells.read(args.function_proof / "receipt.json")
    assert funcs["protocol_sha256"] == digest(args.protocol)
    assert funcs["proof_sha256"] == digest(args.function_proof / "proof.jsonl")
    with (args.function_proof / "proof.jsonl").open() as stream:
        proofs = {(p["manifest"], p["id"]): p for line in stream if (p := json.loads(line))}
    function_outputs = {}
    for spec in (s for s in specs if s["suite"] == "functions"):
        r = proofs[spec["function_manifest"], spec["id"]]
        if not r["time"]:
            excluded[spec["label"]] = "function preflight excluded the variant"
        else:
            mode = spec["configuration"]
            function_outputs[spec["label"]] = {
                role: r[role]["outcomes"].get(mode, r[role]["projections"][mode]) for role in releases
            }
    cells.write(
        args.output / "proof.json",
        {
            "builds": builds,
            "protocol_sha256": digest(args.protocol),
            "planning": planning,
            "sf1_sha256": digest(sf.output / "proof.json"),
            "nullif_sets": nullif_sets,
            "function_outputs": function_outputs,
            "function_proof_sha256": funcs["proof_sha256"],
            "excluded": excluded,
        },
    )


def measure(args, cfg, builds, specs, releases):
    proof = cells.read(args.proof / "proof.json")
    assert proof["builds"] == builds and proof["protocol_sha256"] == digest(args.protocol)
    assert cfg["blocks"] == 9
    assert cells.read(args.inputs)["protocol_sha256"] == digest(args.protocol)
    excluded = proof["excluded"]
    labels = [s for s in specs if s["label"] not in excluded]
    counts = cells.read(NOISE)["samples"]
    tracks = defaultdict(lambda: defaultdict(list))
    failed = {}
    with session(args.protocol) as host:
        args.output.mkdir()
        data = resources(args)
        data["nullif_eligible"] = args.proof / "nullif-final/eligibility.json"
        deadline = time.monotonic() + cfg["statement_session_seconds"]
        with archive(args.output / "samples.jsonl.gz") as stream:
            emit(
                stream,
                {
                    "kind": "session",
                    **host,
                    "builds": builds,
                    "manifest_sha256": digest(MANIFEST),
                    "proof_sha256": digest(args.proof / "proof.json"),
                    "inputs_sha256": digest(args.inputs),
                    "samples": counts,
                },
            )
            for block in range(1, cfg["blocks"] + 1):
                direction = 1 if block % 2 else -1
                for n, spec in enumerate(labels[::direction]):
                    label, suite = spec["label"], spec["suite"]
                    if label in failed:
                        continue
                    for arm in ARMS[::direction]:
                        role = "original" if arm == "before" else "final"
                        release = releases[role]
                        if time.monotonic() >= deadline:
                            failed[label] = f"block {block}, arm {arm}: schedule bound exhausted"
                            break
                        path = args.output / f"{block:02}-{n:03}-{arm}"
                        check_host()
                        status, rows = cells.process(
                            release, spec, counts[suite], path, data, deadline, block
                        )
                        emit(
                            stream,
                            {
                                "kind": "process",
                                "block": block,
                                "arm": arm,
                                "label": label,
                                "status": status,
                                "cell": spec,
                                "records": rows,
                            },
                            roots(args),
                        )
                        if status != "ok":
                            failed[label] = f"block {block}, arm {arm}: {status}"
                            break
                        phases = PHASES if suite == "planning_attribution" else ("primary",)
                        try:
                            if suite == "functions":
                                complete, retained = cells.function_samples(
                                    suite, rows, spec, counts[suite]
                                )
                                expected = proof["function_outputs"][label][role]
                                assert complete["types"] == expected["types"]
                                assert all(r["output_rows"] == expected["rows"] for r in retained)
                            for phase in phases:
                                cell = spec if phase == "primary" else {**spec, "metric": phase}
                                tracks[label, phase][arm].append(cells.metric(cell, rows, counts[suite]))
                        except (AssertionError, KeyError, ValueError):
                            failed[label] = f"block {block}, arm {arm}: retained samples failed validation"
                            break
                print(
                    f"Statement block {block}/{cfg['blocks']}, {len(failed)} incomplete cases", flush=True
                )
    excluded = {**excluded, **failed}
    summary = {
        f"{label}/{metric}": {"status": "ok", **paired(series, cfg["blocks"]), "arms": series}
        for (label, metric), series in tracks.items()
        if label not in excluded
    }
    cells.write(args.output / "comparisons.json", {"measurements": summary, "excluded": excluded})


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("action", choices=("preflight", "measure"))
    for name in ("protocol", "binaries", "candidate", "fixture", "output"):
        cli.add_argument(name, type=lambda p: Path(p).resolve())
    cli.add_argument("--function-proof", type=lambda p: Path(p).resolve())
    cli.add_argument("--inputs", type=lambda p: Path(p).resolve())
    cli.add_argument("--proof", type=lambda p: Path(p).resolve())
    cli.set_defaults(needs_planning=True, nullif_eligible=None, range_eligible=None, stock_cli=None)
    args = cli.parse_args()
    cfg = cells.read(args.protocol)
    releases = {"original": args.binaries, "final": args.candidate}
    builds = {role: source_receipt(path) for role, path in releases.items()}
    assert all(r["source"] == cfg[role] for role, r in builds.items())
    assert digest(MANIFEST) == cfg["statement_manifest_sha256"] and digest(NOISE) == cfg["noise_sha256"]
    (preflight if args.action == "preflight" else measure)(args, cfg, builds, selections(), releases)
