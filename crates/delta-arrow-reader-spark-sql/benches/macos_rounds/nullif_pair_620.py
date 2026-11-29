"""Compare two native macOS release builds across the committed NULLIF inputs."""

import argparse
import gzip
import json
from pathlib import Path
from statistics import median
import sys

sys.dont_write_bytecode = True
import nullif_profile_620 as profile
import preflight
import run as baseline

frozen = profile.frozen
build = profile.build
cells = profile.cells
MODES = ("native", "spark-off", "spark-on")


def cases(config):
    selected = {tuple(value) for value in config["case_keys"]}
    assert len(selected) == len(config["case_keys"])
    assert selected <= set(profile.selectors())
    return [
        {"id": case, "suite": suite, "configuration": mode, "label": f"{case}/{mode}",
         "process_timeout_seconds": config["process_seconds"]}
        for suite, case in profile.selectors() if (suite, case) in selected for mode in MODES
    ]


def verify(args, config, releases):
    args.output.mkdir()
    dedicated = {}
    function_plans = {}
    for arm, release in (("staging", args.binaries), ("candidate", args.candidate)):
        target = args.output / arm
        target.mkdir()
        assert not preflight.nullif(release, target / "nullif", None)
        assert not preflight.function_variants(release, target / "functions", [
            {"suite": "functions", "id": "scalar.conditional.nullif", "function_manifest": "functions/manifest.json"},
        ])
        plans = target / "functions" / "scalar.conditional.nullif" / "plans"
        function_plans[arm] = {mode: (plans / f"{mode}.plan").read_text() for mode in MODES}
        if shape := config.get("spark_plan_fragments", {}).get(arm):
            assert all(shape in function_plans[arm][mode] for mode in MODES[1:]), arm
        receipt = cells.read(target / "nullif" / "eligibility.json")
        assert receipt["binary_sha256"] == releases[arm]["binaries"]["nullif_620"]
        assert len(receipt["sets"]) == 72 and not receipt["excluded"]
        dedicated[arm] = receipt["sets"]
    assert dedicated["staging"] == dedicated["candidate"] == cells.read(profile.ELIGIBILITY)["sets"]
    assert function_plans["staging"]["native"] == function_plans["candidate"]["native"]
    proof = {
        "protocol_sha256": build.digest(args.protocol), "releases": releases, "sets": dedicated["staging"],
        "function_plans": function_plans,
    }
    cells.write(args.output / "proof.json", frozen.safe_record(proof, baseline.roots(args)))


def gaps(raw, decisions):
    process_metrics = {}
    with gzip.open(raw, "rt") as stream:
        header = json.loads(next(stream))
        for line in stream:
            row = json.loads(line)
            if row["status"] != "ok":
                continue
            key = row["cell"]["id"], row["cell"]["configuration"], row["arm"]
            blocks = process_metrics.setdefault(key, {})
            assert row["block"] not in blocks
            blocks[row["block"]] = cells.metric(row["cell"], row["records"], row["samples_per_process"])
    outcome = {}
    for label, result in decisions.items():
        cell_id, mode = label.split("/")
        if mode == "native" or result["status"] != "ok":
            continue
        control = decisions[f"{cell_id}/native"]
        if control["status"] != "ok":
            continue
        comparisons = {}
        for arm in ("before", "after"):
            spark = process_metrics[cell_id, mode, arm]
            native = process_metrics[cell_id, "native", arm]
            assert set(spark) == set(native) == set(range(1, header["blocks"] + 1))
            comparisons[arm] = {
                "native": median(native.values()), "spark": median(spark.values()),
                "spark_minus_native": median(spark[b] - native[b] for b in spark),
                "floor": control["floor"],
            }
        outcome[label] = comparisons
    return outcome


def measure(args, config, releases):
    proof = cells.read(args.proof)
    assert proof["releases"] == releases and proof["protocol_sha256"] == build.digest(args.protocol)
    assert len(proof["sets"]) == 72 and set(proof["function_plans"]) == set(releases)
    raw = args.output / "samples.jsonl.gz"
    picked = cases(config)
    with frozen.session(args.protocol) as stamp:
        args.output.mkdir()
        with frozen.archive(raw) as archive:
            frozen.emit(archive, {"kind": "session", **stamp, "releases": releases, "blocks": config["blocks"],
                                  "cases": picked, "samples": config["samples"],
                                  "proof_sha256": build.digest(args.proof)}, baseline.roots(args))
            timing = baseline.trial(picked, args, config, config["samples"], archive,
                                    {"nullif_eligible": profile.ELIGIBILITY}, "nullif")
    cells.write(args.output / "comparisons.json", {"cells": timing, "native_gaps": gaps(raw, timing)})


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="action", required=True)
    for action, extra in (("preflight", ()), ("measure", ("proof",))):
        sub = commands.add_parser(action)
        for name in ("protocol", "binaries", "candidate", "output", *extra):
            sub.add_argument(name, type=lambda x: Path(x).resolve())
    args = parser.parse_args()
    args.fixture = None
    assert not args.output.is_relative_to(frozen.REPO)
    assert build.git(frozen.REPO, "show", f"HEAD:{args.protocol.relative_to(frozen.REPO)}") == args.protocol.read_text().strip()
    config = cells.read(args.protocol)
    assert config["blocks"] == 9
    assert config["schedule_sha256"] == build.digest(frozen.SCHEDULE)
    rules = cells.read(frozen.SCHEDULE)["samples"]
    assert all(config["samples"][suite] == rules[suite] for suite in profile.TARGETS)
    assert config["baseline_sha256"] == build.digest(profile.BASELINE)
    assert config["eligibility_sha256"] == build.digest(profile.ELIGIBILITY)
    releases = {arm: baseline.source_receipt(release) for arm, release in
                (("staging", args.binaries), ("candidate", args.candidate))}
    for arm, receipt in releases.items():
        assert receipt["source"] == config[arm]
        assert set(receipt["binaries"]) == set(profile.TARGETS)
    assert releases["staging"]["overlays"] == releases["candidate"]["overlays"]
    if args.action == "preflight":
        verify(args, config, releases)
    else:
        measure(args, config, releases)


if __name__ == "__main__":
    main()
