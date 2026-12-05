"""Check the frozen window outputs and run the Spark-only paired schedule."""

import argparse
import gzip
import json
from pathlib import Path
import sys
from tempfile import TemporaryDirectory

sys.dont_write_bytecode = True
HERE = Path(__file__).resolve().parent
BENCHES = HERE.parent
sys.path.insert(0, str(BENCHES / "macos_closing"))
from isolate import cells, digest, measure, source_receipt
from native import call

CASE = "window.window.approx_count_distinct"
MODES = ("spark-off", "spark-on")


def prove(args, cfg, releases):
    with gzip.open(BENCHES / cfg["reference"]) as stream:
        frozen, = [r for line in stream if (r := json.loads(line))["id"] == CASE]
    assert frozen["equal"] and frozen["time"]
    original_case, = [r for r in cells.read(cells.FUNCTIONS)["functions"] if r["id"] == CASE]
    manifest = HERE / "1695-window-spark-proof-manifest.json"
    assert cells.read(manifest)["functions"] == [{**original_case, "native_sql": None}]
    args.proof.mkdir()
    observations = {}
    exports = {}
    for role, directory in (("original", args.original_proof), ("final", args.final_proof)):
        exports[role] = source_receipt(directory)
        assert exports[role]["source"] == releases[role]["source"]
        with TemporaryDirectory(dir=args.proof) as temp:
            root = Path(temp)
            plans = root / "plans"
            status, records = call(directory / "functions", ["preflight", manifest, CASE, plans],
                                   root / "process", cfg["preflight_seconds"])
            assert status == "ok"
            record, = records
            assert [r["configuration"] for r in record["results"]] == list(MODES)
            outcomes = {}
            for row in record["results"]:
                mode = row["configuration"]
                outcomes[mode] = {"rows": row["rows"], "status": row["status"], "types": row["types"],
                                  "input_rows": row["source_guard_rows"],
                                  "rows_sha256": digest(plans / f"{mode}.rows.json")}
            projections = {r["configuration"]: r for r in record["baselines"]}
            observations[role] = {"outcomes": outcomes, "projections": projections}
    excluded = {}
    for mode in MODES:
        expected = frozen["original"]
        if any(obs["outcomes"][mode] != expected["outcomes"][mode]
               or obs["projections"][mode] != expected["projections"][mode]
               for obs in observations.values()):
            excluded[f"functions/{CASE}/{mode}"] = "Frozen rows or executed types differ."
    cells.write(args.proof / "proof.json",
                {"builds": releases, "row_export_builds": exports, "functions": {CASE: observations},
                 "protocol_sha256": digest(args.protocol), "excluded": excluded})


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("action", choices=("prove", "measure"))
    for name in ("protocol", "original", "final", "original_proof", "final_proof", "proof", "output"):
        cli.add_argument(name, type=lambda s: Path(s).resolve())
    args = cli.parse_args()
    cfg = cells.read(args.protocol)
    builds = {role: source_receipt(getattr(args, role)) for role in ("original", "final")}
    assert all(builds[k]["source"] == cfg[k] for k in builds)
    assert builds["original"]["overlays"] == builds["final"]["overlays"]
    assert all(digest(BENCHES / f) == h for f, h in cfg["inputs"].items())
    if args.action == "prove":
        prove(args, cfg, builds)
    else:
        measure(args, cfg, builds)
