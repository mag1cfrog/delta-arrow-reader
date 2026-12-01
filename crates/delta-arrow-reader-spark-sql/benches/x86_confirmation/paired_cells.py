"""Run one committed Linux x86 statement session and retain its paired process samples."""

import argparse
import gzip
import json
from pathlib import Path
from statistics import median
import tempfile
import time

from cells_linux import prepare_delta, read_json, run_cell
from linux_session import BENCHES, capture_samples, protocol_root, session
from native import paired, safe_record
from verify_sf1 import sha256, verify


def check_receipt(release, commit):
    receipt = read_json(release / "receipt.json")
    assert receipt["source"] == commit and receipt["profile"] == "release"
    assert all(sha256(release / name) == expected for name, expected in receipt["binaries"].items())
    return receipt


def trial(cases, releases, counts, work, resources, archive, block_count, deadline, noise):
    names = ("a", "b") if noise else ("before", "after", "a", "b")
    series = {c["label"]: {n: [] for n in names} for c in cases}
    failures = {}
    for i in range(block_count):
        direction = -1 if i % 2 else 1
        for cell in cases[::direction]:
            label = cell["label"]
            if label in failures:
                continue
            for arm in names[::direction]:
                if time.monotonic() >= deadline:
                    raise TimeoutError("session deadline")
                side = "after" if arm == "after" else "before"
                picked = cell
                if cell.get("reference") and not noise and arm != "after":
                    picked = {**cell, "configuration": cell["reference"], "id": cell.get("reference_id", cell["id"])}
                count = counts[cell["suite"]]
                with tempfile.TemporaryDirectory(dir=work) as temp:
                    path = Path(temp)
                    bounds = ((path, "CELL"), (work, "WORK"), (resources["snapshot"], "SNAPSHOT"),
                              (BENCHES, "BENCHES"))
                    def retain(binary, status, records, peak):
                        archive.write(json.dumps({"block": i + 1, "label": label, "arm": arm,
                                                  "binary": binary, "status": status, "source": side, "cell": picked,
                                                  "retained": count, "process_peak_rss_bytes": peak,
                                                  "records": safe_record(records, bounds)}) + "\n")
                        archive.flush()
                    with capture_samples(retain):
                        record, cost = run_cell(releases[side], picked, count, path / "run", resources, i + 1)
                if cost is None:
                    failures[label] = {"status": record["status"], "block": i + 1, "arm": arm}
                    break
                series[label][arm].append(cost)
        print(f"block {i + 1}/{block_count}", flush=True)
    results = {}
    for label, arms in series.items():
        if label in failures:
            results[label] = failures[label]
            continue
        if noise:
            arms = {**arms, "before": arms["a"], "after": arms["b"]}
        results[label] = {"status": "ok", **paired(arms, block_count)}
        if noise:
            cost = abs((median(arms["a"]) + median(arms["b"])) / 2)
            results[label]["floor_fraction"] = results[label]["floor"] / cost if cost else None
    return results


def main(args):
    spec = read_json(args.protocol)
    refs = {"before": args.before, "after": args.after}
    receipts = {s: check_receipt(p, spec[s]) for s, p in refs.items()}
    assert receipts["before"]["rustc"] == receipts["after"]["rustc"]
    assert spec["blocks"] >= 9
    args.output.mkdir(parents=True, exist_ok=False)
    # The protocol may select an existing, immutable manifest by path and digest.
    manifest = BENCHES / spec["manifest"]
    assert sha256(manifest) == spec["manifest_sha256"]
    cells = read_json(manifest)[spec["selection"]]
    assert len({c["label"] for c in cells}) == len(cells)
    fixture = verify(args.base, args.snapshot)
    nullif = [c["id"] for c in cells if c["suite"].startswith("nullif_620")]
    if nullif:
        eligibility = read_json(args.nullif_eligible)
        verified = eligibility.get("verified_ids") or [r["id"] for r in eligibility["sets"]]
        assert set(nullif) <= set(verified) and not set(nullif).intersection(eligibility["excluded"])
    deadline = time.monotonic() + spec["max_seconds"]
    with session(args.protocol) as host, gzip.open(args.output / "samples.jsonl.gz", "xt") as archive:
        assert receipts["before"]["rustc"] == host["rustc"]
        archive.write(json.dumps({"host": host, "sources": {s: r["source"] for s, r in receipts.items()},
                                  "binaries": {s: r["binaries"] for s, r in receipts.items()},
                                  "protocol_sha256": sha256(args.protocol), "fixture": fixture,
                                  "nullif_eligibility_sha256": sha256(args.nullif_eligible) if nullif else None}) + "\n")
        with tempfile.TemporaryDirectory(dir=args.output) as temp:
            work = Path(temp)
            resources = {"snapshot": args.snapshot, "planning_delta": work / "delta",
                         "nullif_eligible": args.nullif_eligible}
            if any(c["suite"].startswith("planning") for c in cells):
                prepare_delta(args.before / "planning", resources["planning_delta"])
            counts = dict(spec["samples"])
            first = trial(cells, refs, counts, work, resources, archive, spec["blocks"], deadline, spec["noise"])
            second = {}
            if spec["noise"]:
                raised = {c["suite"] for c in cells if (row := first[c["label"]])["status"] == "ok" and
                          (row["floor_fraction"] is None or row["floor_fraction"] > 0.03)}
                counts.update({suite: 9 for suite in raised})
                repeat = [c for c in cells if c["suite"] in raised and first[c["label"]]["status"] == "ok"]
                if repeat:
                    second = trial(repeat, refs, counts, work, resources, archive, spec["blocks"], deadline, True)
    report = {"protocol": str(args.protocol.relative_to(protocol_root(args.protocol))), "host": host, "first": first,
              "repeat": second, "retained_samples": counts}
    (args.output / "results.json").write_text(json.dumps(report, indent=2) + "\n")


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    for name in ("protocol", "before", "after", "base", "snapshot", "nullif_eligible", "output"):
        cli.add_argument(name, type=lambda p: Path(p).resolve())
    main(cli.parse_args())
