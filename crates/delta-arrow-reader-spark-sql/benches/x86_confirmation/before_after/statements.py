"""Check and time the closing SQL and controls against both local releases."""

import argparse
from collections import defaultdict
import gzip
import hashlib
import json
from pathlib import Path
from statistics import median
import tempfile
import time

# Import the Linux runner modules from the commit pinned in protocol.json.
from cells_linux import frozen, prepare_delta, read_json, run_cell
from linux_session import BENCHES, capture_samples, invoke, session
from native import paired, safe_record
from paired_cells import check_receipt
from verify_sf1 import verify, sha256

ARMS = ("before", "after", "a", "b")


def selection(protocol):
    path = BENCHES / protocol["statement_manifest"]
    assert sha256(path) == protocol["statement_manifest_sha256"]
    manifest = read_json(path)["cells"]
    cells = {}
    for row in manifest:
        for mode, name in ((row["configuration"], row["id"]), (row["reference"], row.get("reference_id", row["id"]))):
            label = f"{row['suite']}/{name}/{mode}"
            spec = {k: row[k] for k in ("suite", "function_manifest", "expected_rows") if k in row}
            cells[label] = {**spec, "label": label, "id": name, "configuration": mode}
    assert len(manifest) == protocol["statement_selections"] and len(cells) == protocol["unique_statement_arms"]
    return manifest, list(cells.values())


def digest_json(value):
    return hashlib.sha256(json.dumps(value, sort_keys=True, separators=(",", ":")).encode()).hexdigest()


def planning(name, releases, delta):
    outcomes = {}
    excluded = []
    for side, release in releases.items():
        status, rows, _, _ = invoke(release / "planning", ["preflight", delta, name], 180)
        modes = {r["configuration"]: r for r in rows if r.get("kind") == "equivalence"}
        outcomes[side] = {}
        if status != "ok" or set(modes) != set(frozen.CONFIGURATIONS["planning"]):
            excluded.append(f"{side} planning preflight {status}, {len(modes)} modes")
        for mode, row in modes.items():
            result = row["result"]
            outcomes[side][mode] = {"rows": len(result["rows"]), "types": result["arrow_types"],
                                    "result_sha256": digest_json([result["schema"], result["arrow_types"], result["rows"]])}
            if not row["matches"] or row["extra_delta_io"]:
                excluded.append(f"{side}/{mode} differs from native on rows, schema or file I/O")
    if outcomes["before"] != outcomes["after"]:
        excluded.append("cross-release planning outputs differ")
    return outcomes, excluded


def preflight_file(suite, name, modes, releases, scratch, snapshot, expected_rows):
    """Release typed exports per statement, after all native and cross-build comparisons."""
    outcomes, paths, errors = {}, {}, []
    for side, release in releases.items():
        outcomes[side] = {}
        folder = scratch / side
        folder.mkdir()
        if suite == "nullif_620":
            code, rows, _, _ = invoke(release / "nullif_620", ["preflight", "nullif", folder, 1, "-", name], 300)
            records = {r["configuration"]: r for r in rows if r.get("kind") == "preflight"}
            if code != "ok" or set(records) != set(modes):
                errors.append(f"{side} NULLIF preflight {code}, {len(records)} modes")
        else:
            records = {}
            for mode in modes:
                work = folder / mode
                work.mkdir()
                code, rows, _, _ = invoke(release / "execution", [*frozen.PREFIX[suite], "preflight", snapshot, work, mode, name], 300)
                if code != "ok" or len(rows) != 1:
                    errors.append(f"{side}/{mode} SF1 preflight {code}, {len(rows)} records")
                    continue
                records[mode] = rows[0]
        for mode, row in records.items():
            assert row["id"] == name and row["configuration"] == mode
            paths[side, mode] = Path(row["ipc_path"])
            evidence = {"rows": row["rows"], "ipc_sha256": sha256(paths[side, mode])}
            if suite == "nullif_620":
                evidence["types"] = list(dict.fromkeys(row["executed_types"]))
                if not row["formula_match"] or row["rows"] != row["expected_rows"]:
                    errors.append(f"{side}/{mode} differs from the independent formula")
            else:
                evidence.update(types=row["arrow_types"], schema=row["sql_schema"])
                io = row["source_io"]
                evidence["io"] = {k: io[k] for k in ("distinct_source_files", "source_file_count", "source_bytes_received", "recorded_range_bytes")}
                if not io["counters_complete"] or io["source_bytes_received"] != io["recorded_range_bytes"] or row["rows"] != expected_rows:
                    errors.append(f"{side}/{mode} has incomplete source or row evidence")
            outcomes[side][mode] = evidence

    def compare(left, right, require_same_io):
        if left not in paths or right not in paths:
            return
        a, b = (outcomes[r][m] for r, m in (left, right))
        if any(a.get(k) != b.get(k) for k in ("rows", "types", "schema")):
            errors.append(f"{left} vs {right}: row count or executed types differ")
            return
        if require_same_io and a.get("io") != b.get("io"):
            errors.append(f"{left} vs {right}: source I/O differs")
        binary = releases["after"] / ("nullif_620" if suite == "nullif_620" else "execution")
        code, rows, _, _ = invoke(binary, ["compare", paths[left], paths[right]], 300)
        if code != "ok" or len(rows) != 1 or not rows[0].get("equal") or rows[0].get("rows_compared", a["rows"]) != a["rows"]:
            errors.append(f"{left} vs {right}: decoded IPC comparison {code}")
            # Retain these exact outputs in the external evidence root for diagnosis.
            import shutil
            out = scratch.parent / "mismatches" / suite / name
            out.mkdir(parents=True, exist_ok=True)
            for role, mode in (left, right):
                dest = out / f"{role}-{mode}.arrow"
                if not dest.exists():
                    shutil.copyfile(paths[role, mode], dest)
    reference = "native" if "native" in modes else "spark-off"
    for mode in modes:
        compare(("before", mode), ("after", mode), True)
        if mode != reference:
            for role in releases:
                compare((role, reference), (role, mode), False)
    return outcomes, errors


def proof(args, protocol, cells, releases):
    assert args.function_proof.is_file()
    with gzip.open(args.function_proof, "rt") as stream:
        funcs = {(r["manifest"], r["id"]): r for line in stream if (r := json.loads(line))}
    grouped = defaultdict(list)
    for spec in cells:
        grouped[spec["suite"], spec["id"]].append(spec)
    results = {}
    delta = args.output / "planning-delta"
    deadline = time.monotonic() + protocol["statement_preflight_seconds"]
    with session(args.protocol):
        prepare_delta(releases["after"] / "planning", delta)
        for (suite, name), group in grouped.items():
            if time.monotonic() >= deadline:
                outcomes, errors = {}, ["statement preflight time bound"]
            elif suite == "planning_attribution":
                outcomes, errors = planning(name, releases, delta)
            elif suite == "functions":
                row = funcs[group[0]["function_manifest"], name]
                outcomes = {s: {**row.get(s, {}).get("projections", {}), **row.get(s, {}).get("outcomes", {})} for s in releases}
                errors = [] if row["time"] else ["see function preflight"]
            else:
                assert suite in frozen.PREFIX or suite == "nullif_620"
                with tempfile.TemporaryDirectory(dir=args.output) as scratch:
                    outcomes, errors = preflight_file(suite, name, [r["configuration"] for r in group],
                        releases, Path(scratch), args.snapshot, group[0].get("expected_rows"))
            for spec in group:
                mode = spec["configuration"]
                results[spec["label"]] = {"errors": errors.copy(), "outputs": {s: outcomes.get(s, {}).get(mode) for s in releases}}
            print(suite, name, "checked", flush=True)
    for side in releases:
        for mode in ("spark-off", "spark-on"):
            names = [f"parsers/{n}/{mode}" for n in ("interval_day_time", "interval_day_time_input")]
            left, right = (results[n]["outputs"][side] for n in names)
            if not left or not right or left.get("io") != right.get("io"):
                results[names[0]]["errors"].append(f"{side} matched projection has different source I/O")
    proof = {"protocol_sha256": sha256(args.protocol), "function_proof_sha256": sha256(args.function_proof), "cells": results}
    roots = ((args.output, "PROOF"), (args.snapshot, "SNAPSHOT"), (Path.home(), "HOME_ROOT"))
    (args.output / "proof.json").write_text(json.dumps(safe_record(proof, roots), separators=(",", ":")) + "\n")
    allowed = [s["id"] for s in cells if s["suite"] == "nullif_620" and s["configuration"] == "native" and not results[s["label"]]["errors"]]
    (args.output / "nullif.json").write_text(json.dumps({"verified_ids": allowed, "excluded": sorted({s["id"] for s in cells if s["suite"] == "nullif_620"} - set(allowed))}) + "\n")


def measure(args, protocol, manifest, cells, releases):
    gate = read_json(args.proof / "proof.json")
    assert gate["protocol_sha256"] == sha256(args.protocol) and set(gate["cells"]) == {r["label"] for r in cells}
    data = {"snapshot": args.snapshot, "planning_delta": args.proof / "planning-delta", "nullif_eligible": args.proof / "nullif.json"}
    tracks = defaultdict(lambda: defaultdict(list))
    failed = {k: r["errors"] for k, r in gate["cells"].items() if r["errors"]}
    deadline = time.monotonic() + protocol["statement_session_seconds"]
    with session(args.protocol) as host, gzip.open(args.output / "samples.jsonl.gz", "xt") as raw:
        def emit(record):
            raw.write(json.dumps(record, separators=(",", ":")) + "\n")
            raw.flush()
        emit({"host": host, "protocol_sha256": sha256(args.protocol), "proof_sha256": sha256(args.proof / "proof.json"),
              "binaries": {s: read_json(p / "receipt.json")["binaries"] for s,p in releases.items()}})
        for b in range(protocol["blocks"]):
            direction = -1 if b % 2 else 1
            for cell in cells[::direction]:
                label, suite = cell["label"], cell["suite"]
                if label in failed: continue
                for arm in ARMS[::direction]:
                    if time.monotonic() >= deadline:
                        failed[label] = [f"block {b+1} {arm}: statement schedule bound"]
                        break
                    role = "before" if arm == "before" else "after"
                    count = protocol["samples"][suite]
                    with tempfile.TemporaryDirectory(dir=args.output) as scratch:
                        path = Path(scratch)
                        def retain(binary, status, rows, peak):
                            bounds = ((path, "CELL"), (args.proof, "PROOF"), (args.snapshot, "SNAPSHOT"), (Path.home(), "HOME_ROOT"))
                            emit({"block": b+1, "arm": arm, "label": label, "status": status, "retained": count,
                                  "records": safe_record(rows, bounds), "process_peak_rss_bytes": peak})
                        try:
                            with capture_samples(retain):
                                receipt, cost = run_cell(releases[role],cell,count,path/"run",data,b+1)
                            if cost is None:
                                failed[label] = [f"block {b+1} {arm}: {receipt['status']}"]
                                break
                            rows = receipt["records"]
                            if suite == "functions":
                                row, vals = frozen.function_samples(suite,rows,cell,count)
                                expected = gate["cells"][label]["outputs"][role]
                                assert row["types"] == expected["types"] and all(s["output_rows"] == expected["rows"] for s in vals)
                            if suite == "planning_attribution":
                                for phase in ("logical_ns","physical_ns","total_ns"):
                                    tracks[label+"/"+phase][arm].append(frozen.metric({**cell,"metric":phase},rows,count))
                            else:
                                tracks[label+"/primary"][arm].append(cost)
                        except (AssertionError, KeyError, ValueError) as error:
                            failed[label] = [f"block {b+1} {arm}: retained sample validation ({type(error).__name__})"]
                            break
            print(f"statement block {b+1}/{protocol['blocks']}",flush=True)
    for mode in ("native-configured","spark-off","spark-on"):
        names = [f"planning_attribution/{c['id']}/{mode}" for c in manifest if c["suite"] == "planning_attribution" and c["configuration"] == "spark-off" and c["id"].startswith("paired/")]
        assert len(names)==25
        combined = f"planning_attribution/paired/logical_median/{mode}"
        if any(n in failed for n in names):
            failed[combined] = ["requires all 25 paired planning statements"]
        else:
            tracks[combined+"/logical_ns"] = {a:[median(tracks[n+"/logical_ns"][a][i] for n in names) for i in range(protocol["blocks"])] for a in ARMS}
    for c in manifest:
        if "reference_id" not in c: continue
        left = f"{c['suite']}/{c['reference_id']}/{c['reference']}"
        right = f"{c['suite']}/{c['id']}/{c['configuration']}"
        label = right + "/minus_projection"
        if right in failed or left in failed:
            failed[label] = ["requires the cast and its matched projection"]
        else:
            tracks[label+"/primary"] = {a:[v-u for v,u in zip(tracks[right+"/primary"][a],tracks[left+"/primary"][a],strict=True)] for a in ARMS}
    held = {k:v for k,v in tracks.items() if k.rsplit("/",1)[0] not in failed}
    report = {"measurements":{k:{"arms":v,**paired(v,protocol["blocks"])} for k,v in held.items()},"excluded":failed}
    with gzip.open(args.output/"results.json.gz","xt") as out: json.dump(report,out,separators=(",",":"))


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("command", choices=("proof", "measure"))
    for name in ("protocol","before","after","base","snapshot","output"):
        cli.add_argument(name,type=lambda p:Path(p).resolve())
    cli.add_argument("--proof",type=Path)
    cli.add_argument("--function-proof", type=Path)
    args=cli.parse_args()
    protocol=read_json(args.protocol)
    releases={"before":args.before,"after":args.after}
    for role,release in releases.items(): check_receipt(release,protocol[role])
    verify(args.base,args.snapshot)
    manifest,cells=selection(protocol)
    args.output.mkdir(parents=True,exist_ok=False)
    if args.command=="proof": proof(args,protocol,cells,releases)
    else: measure(args,protocol,manifest,cells,releases)
