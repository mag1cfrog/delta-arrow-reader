"""Build a prefix of the frozen window fixture and compare all three configurations."""

import argparse
from collections import defaultdict
import json
from pathlib import Path
import sys
from tempfile import TemporaryDirectory
import time
from unittest.mock import patch

sys.dont_write_bytecode = True
HERE = Path(__file__).resolve().parent
BENCHES = HERE.parent
sys.path.insert(0, str(BENCHES / "macos_closing"))
from function_proof import build, build_proof
from isolate import archive, cells, check_host, digest, emit, paired, session, source_receipt
from native import call

CASE = "window.window.approx_count_distinct"
MODES = ("native", "spark-off", "spark-on")
ARMS = ("before", "after", "a", "b")


def compile_release(args):
    base = build.overlay

    def overlay(workspace, targets):
        paths = base(workspace, targets)
        path = workspace / "benches/functions.rs"
        text = paths[path]
        old = "const ROWS: usize = 1_000_000;"
        assert text.count(old) == 1
        paths[path] = text.replace(old, "const ROWS: usize = 32_768;")
        return paths

    with patch.object(build, "overlay", overlay):
        if args.kind == "proof":
            build_proof(args)
        else:
            build.build(args.source, args.worktree, args.target, args.output, ("functions",))


def prove(args, cfg, releases):
    args.output.mkdir()
    rows = cfg["rows"]
    proofs = {}
    excluded = {}
    for role, directory in (("original", args.original_proof), ("final", args.final_proof)):
        receipt = source_receipt(directory)
        assert receipt["source"] == releases[role]["source"]
        with TemporaryDirectory(dir=args.output) as temp:
            root = Path(temp)
            plans = root / "plans"
            status, records = call(directory / "functions", ["preflight", cells.FUNCTIONS, CASE, plans],
                                   root / "process", cfg["preflight_seconds"])
            assert status == "ok"
            record, = records
            expected = cfg["prefix_sha256"]
            assert record["input_rows"] == rows
            outcomes = {}
            for row in record["results"]:
                mode = row["configuration"]
                if row["status"] == "ok":
                    outcomes[mode] = {"rows": row["rows"], "types": row["types"],
                                      "input_rows": row["source_guard_rows"],
                                      "sha256": digest(plans / f"{mode}.rows.json"),
                                      "plan": (plans / f"{mode}.plan").read_text()}
                else:
                    outcomes[mode] = {"status": row["status"]}
            for mode in MODES:
                row = outcomes[mode]
                if (row.get("sha256") != expected or row.get("types") != ["Int64", "Int64"]
                        or row.get("input_rows") != rows or row.get("rows") != rows):
                    excluded[mode] = "Prefix rows or executed types differ."
            projections = {r["configuration"]: r for r in record["baselines"]}
            assert all(projections[m]["rows"] == rows and projections[m]["types"] ==
                       ["Int64", "Int32", "Int64"] for m in MODES)
            proofs[role] = {"release": receipt, "outcomes": outcomes, "projections": projections}
    cells.write(args.output / "proof.json", {"builds": releases, "protocol_sha256": digest(args.protocol),
                "proofs": proofs, "excluded": excluded})


def measure(args, cfg, releases):
    proof = cells.read(args.proof / "proof.json")
    assert proof["protocol_sha256"] == digest(args.protocol) and proof["builds"] == releases
    failed = dict(proof["excluded"])
    values = defaultdict(lambda: defaultdict(list))
    with session(args.protocol) as host:
        args.output.mkdir()
        deadline = time.monotonic() + cfg["session_seconds"]
        with archive(args.output / "samples.jsonl.gz") as stream:
            emit(stream, {"kind": "session", **host, "builds": releases,
                          "protocol_sha256": digest(args.protocol), "proof_sha256": digest(args.proof / "proof.json")})
            for block in range(1, 10):
                step = 1 if block % 2 else -1
                for mode in MODES[::step]:
                    if mode in failed:
                        continue
                    for arm in ARMS[::step]:
                        check_host()
                        role = "original" if arm == "before" else "final"
                        cell = {"configuration": mode, "suite": "functions", "id": CASE,
                                "process_timeout_seconds": cfg["process_seconds"]}
                        status, recs = cells.process(getattr(args, role), cell, 9,
                            args.output / f"{block:02}-{mode}-{arm}", {}, deadline, block)
                        emit(stream, {"kind": "process", "cell": cell, "block": block, "arm": arm,
                                      "status": status, "records": recs},
                             ((args.output, "SESSION"), (BENCHES, "BENCHES"), (Path.home(), "LOCAL_ROOT")))
                        if status != "ok":
                            failed[mode] = f"block {block} {arm} {status}"
                            break
                        complete, samples = cells.function_samples("window_prefix", recs, cell, 9)
                        assert complete["types"] == ["Int64", "Int64"]
                        assert [s["iteration"] for s in samples] == list(range(1, 10))
                        assert all(s["input_rows"] == s["output_rows"] == cfg["rows"] for s in samples)
                        values[mode][arm].append(cells.median([s["increment_ns"] / cfg["rows"] for s in samples]))
    comparisons = {m: paired(values[m], 9) for m in MODES if m not in failed}
    for mode in MODES[1:]:
        if mode not in failed and "native" not in failed:
            native = values["native"]
            comparisons[mode]["vs_native"] = paired({"before": native["after"], "after": values[mode]["after"],
                                                     "a": native["a"], "b": native["b"]}, 9)
    cells.write(args.output / "comparisons.json", {"measurements": comparisons, "excluded": failed})


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    commands = cli.add_subparsers(dest="action", required=True)
    cmd = commands.add_parser("build")
    cmd.add_argument("source")
    for name in ("worktree", "target", "output"):
        cmd.add_argument(name, type=lambda p: Path(p).resolve())
    cmd.add_argument("kind", choices=("proof", "timing"))
    for action in ("prove", "measure"):
        cmd = commands.add_parser(action)
        for name in ("protocol", "original", "final", "original_proof", "final_proof", "proof", "output"):
            cmd.add_argument(name, type=lambda p: Path(p).resolve())
    args = cli.parse_args()
    if args.action == "build":
        compile_release(args)
    else:
        cfg = cells.read(args.protocol)
        assert all(digest(BENCHES / f) == h for f, h in cfg["inputs"].items())
        releases = {role: source_receipt(getattr(args, role)) for role in ("original", "final")}
        assert all(releases[role]["source"] == cfg[role] for role in releases)
        assert releases["original"]["overlays"] == releases["final"]["overlays"]
        (prove if args.action == "prove" else measure)(args, cfg, releases)
