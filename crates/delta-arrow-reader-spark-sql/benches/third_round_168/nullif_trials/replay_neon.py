"""Recheck the same DOUBLE cells with a packed-equality reference."""

import argparse
import gzip
import json
from functools import partial
from pathlib import Path
from statistics import median
import sys
from unittest.mock import patch

sys.dont_write_bytecode = True
import account
from summarize import aa, decide, difference, write_csv

HERE = Path(__file__).resolve().parent
KERNEL = HERE / "reference_neon.rs"
ROLES = ("ordinary", "reference")


def config(path):
    cfg = account.identity(account.cells.read(path))
    assert cfg["packed_runner_sha256"] == account.build.digest(Path(__file__))
    assert cfg["packed_kernel_sha256"] == account.build.digest(KERNEL)
    return cfg


def packed_overlay(original_reference, original, workspace, targets):
    paths = original_reference(original, workspace, targets)
    path = workspace / "benches/third_round_168/nullif_trials/reference.rs"
    marker = "use arrow::buffer::{BooleanBuffer, NullBuffer};\n"
    text = account.build.replace(paths[path], marker, "")
    start = text.index("fn equal(")
    end = text.index("#[derive", start)
    paths[path] = (
        text[:start]
        + '#[path = "reference_neon.rs"]\nmod packed;\nuse packed::nullif;\n\n'
        + text[end:]
    )
    paths[path.with_name(KERNEL.name)] = KERNEL.read_text()
    return paths


def prepare(args, cfg, builds):
    old = args.previous
    data = account.cells.read(old)
    saved = account.BENCHES / "reports/third-round-620-accounting-proof.json.gz"
    assert gzip.decompress(saved.read_bytes()) == old.read_bytes()
    assert data["builds"]["ordinary"] == builds["ordinary"]
    proofs = [r for r in data["checks"] if r["release"] == "ordinary"]
    assert len(proofs) == 138 and not data["excluded"]
    for row in proofs:
        binary = old.parent / "ordinary" / row["case"] / "ipc" / f"{row['case']}-{row['mode']}.arrow"
        assert row["equal"] and account.build.digest(binary) == row["output_ipc_sha256"]

    def reuse(*_args):
        args.output.mkdir()
        (args.output / "ordinary").symlink_to(old.parent / "ordinary", target_is_directory=True)
        account.cells.write(
            args.output / "proof.json",
            {"source": cfg["source"], "protocol_sha256": account.build.digest(args.protocol),
             "checks": proofs, "excluded": {}, "ordinary_reference_sha256": account.build.digest(old)},
        )

    # The shared preflight signature accepts an observer receipt. This replay
    # inherits the first session's typed proof and measures only two releases.
    prior_builds = builds | {"observed": data["builds"]["observed"]}
    with patch.object(account.base, "preflight", reuse):
        account.prove(args, cfg, prior_builds)
    receipt = args.output / "proof.json"
    measured = account.cells.read(receipt)
    measured["builds"] = builds
    account.cells.write(receipt, measured)


def measure(args, cfg, builds):
    schedule = account.schedule

    def replay(cfg, excluded):
        return [row for row in schedule(cfg, excluded) if not row[2].startswith("observed")]

    with patch.object(account, "schedule", replay), patch.object(account, "PHASES", ()):
        account.measure(args, cfg, builds)


def elapsed(args, cfg):
    arms = {}
    with gzip.open(args.raw, "rt") as stream:
        session = json.loads(stream.readline())
        assert session["kind"] == "session"
        assert session["expected_processes"] == 4140 and session["expected_samples"] == 528120
        for line in stream:
            row = json.loads(line)
            assert row["status"] == "ok" and row["kind"] == "process"
            key = row["cell"]["id"], row["cell"]["configuration"], row["arm"]
            values = arms.setdefault(key, {})
            assert row["block"] not in values
            values[row["block"]] = median(r["execution_ns"] for r in row["records"] if r["kind"] == "sample")
    rows = []
    for target in cfg["targets"]:
        case, mode = target["case"], target["configuration"]
        spark = arms[case, mode, "before"]
        native = arms[case, "native", "before"]
        reference = arms[case, "native", "reference"]
        spark_floor = aa(arms[case, mode, "a"], arms[case, mode, "b"])
        native_floor = aa(arms[case, "native", "a"], arms[case, "native", "b"])
        total_floor = spark_floor + native_floor
        gap = difference(spark, native)
        kernel_gap = difference(reference, native)
        removable = difference(spark, reference)
        rows.append(
            {"case": case, "configuration": mode, "spark_ns": median(spark.values()),
             "native_ns": median(native.values()), "reference_kernel_ns": median(reference.values()),
             "spark_native_ns": gap, "spark_native_floor_ns": total_floor,
             "spark_native_decision": decide(gap, total_floor),
             "reference_native_ns": kernel_gap, "reference_native_floor_ns": native_floor,
             "reference_native_decision": decide(kernel_gap, native_floor),
             "spark_reference_ns": removable, "spark_reference_floor_ns": total_floor,
             "spark_reference_decision": decide(removable, total_floor),
             "paired_median_residual_ns": gap - kernel_gap - removable}
        )
    assert len(rows) == 90
    write_csv(args.output, rows)
    print("Packed DOUBLE reference table", len(rows), "rows", flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    actions = parser.add_subparsers(dest="action", required=True)
    for action, names in (
        ("build", ("worktree", "target")),
        ("proof", (*ROLES, "frozen_reference", "previous")),
        ("measure", (*ROLES, "proof")),
        ("summary", ("raw",)),
    ):
        sub = actions.add_parser(action)
        for key in ("protocol", *names, "output"):
            sub.add_argument(key, type=lambda p: Path(p).resolve())
    args = parser.parse_args()
    cfg = config(args.protocol)
    if args.action == "build":
        args.role = "reference"
        original_reference_overlay = account.reference_overlay
        with patch.object(account, "reference_overlay", partial(packed_overlay, original_reference_overlay)):
            account.make_build(args, cfg)
    elif args.action == "summary":
        elapsed(args, cfg)
    else:
        with patch.object(account, "ROLES", ROLES):
            builds = account.releases(args, cfg)
        assert builds["reference"]["overlays"][f"benches/third_round_168/nullif_trials/{KERNEL.name}"] == cfg["packed_kernel_sha256"]
        if args.action == "proof":
            prepare(args, cfg, builds)
        else:
            measure(args, cfg, builds)


if __name__ == "__main__":
    main()
