"""Run the statement and function cells selected by the frozen manifests."""

import json
from pathlib import Path
from statistics import median
import sys

from linux_session import BENCHES, invoke

sys.path.insert(0, str(BENCHES / "macos_baseline"))
import cells as frozen


def run_cell(release, cell, count, scratch, resources, block):
    suite, name, mode = (cell[k] for k in ("suite", "id", "configuration"))
    scratch.mkdir(parents=True)
    prefix = ["--macos-samples", count]  # Frozen sample-count flag, shared by both platforms.
    binary = release / suite
    if suite in ("functions", "regression_windows_1512"):
        binary = release / "functions"
        manifest = BENCHES / cell.get("function_manifest", "functions/manifest.json")
        args = [*prefix, "measure", manifest, name, mode]
    elif suite in frozen.PREFIX:
        binary = release / "execution"
        args = [*prefix, *frozen.PREFIX[suite], "measure", resources["snapshot"], scratch, mode, name]
    elif suite == "planning_attribution":
        args = [*prefix, "measure", resources["planning_delta"], mode, block, "-", name]
    elif suite == "planning":
        args = [*prefix, "measure", resources["planning_delta"], mode, block, "main",
                BENCHES / "planning/eligibility.jsonl", name]
    elif suite in ("nullif_620", "nullif_620_recheck"):
        binary = release / "nullif_620"
        args = [*prefix, "measure", name.split("-")[0], mode, block, resources["nullif_eligible"], name]
    else:
        raise ValueError(f"unknown cell suite {suite}")
    status, rows, peak, _ = invoke(binary, args, cell.get("process_timeout_seconds", 300))
    receipt = {"status": status, "process_peak_rss_bytes": peak, "records": rows}
    if status != "ok":
        return receipt, None
    if suite in frozen.PREFIX:
        row, = rows
        samples = row["samples"]
        assert (row["id"], row["configuration"]) == (name, mode)
        assert row["process_peak_rss_bytes"] > 0 and len(samples) == count
        assert all(s["source_io"]["counters_complete"] for s in samples)
        if "expected_rows" in cell:
            assert all(s["rows"] == cell["expected_rows"] for s in samples)
        cost = median(s[cell.get("metric", "query_complete_ns")] for s in samples)
    else:
        cost = frozen.metric(cell, rows, count)
    return receipt, cost


def prepare_delta(binary, directory):
    status, rows, _, _ = invoke(binary, ["prepare", directory], 60)
    assert status == "ok" and len(rows) == 1 and rows[0]["rows"] == 1024 and rows[0]["version"] == 0


def read_json(path):
    return json.loads(Path(path).read_bytes())
