"""Locate closing statement differences in source-pinned, uninstrumented releases."""

import argparse
from collections import defaultdict
import gzip
import json
from pathlib import Path
import sys
import time
from types import SimpleNamespace

sys.dont_write_bytecode = True
BENCHES = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(BENCHES / "macos_closing"))
from statements import PHASES, archive, cells, check_host, digest, emit, paired, planning_check, session, source_receipt
from date_fallback_session import legacy_runner, read_export


def read_reference(cfg):
    with gzip.open(BENCHES / cfg["reference"]) as stream:
        return json.load(stream)


def preflight(args, cfg, paths, builds):
    args.output.mkdir()
    frozen = read_reference(cfg)
    evidence, excluded = {}, {}
    limit = time.monotonic() + cfg["preflight_seconds"]
    original = paths["original"]
    if cfg["binary"] == "planning_attribution":
        data = args.output / "planning-delta"
        cells.prepare_planning(original, data)
    with legacy_runner("execution/run.py") as helper:
        for role, directory in paths.items():
            if cfg["binary"] == "planning_attribution":
                spec = SimpleNamespace(output=args.output / role)
                rows, errors = planning_check(spec, cfg["cells"], {"original": original, "final": directory}, data, limit)
                for label, result in rows.items():
                    if result != frozen["planning"][label]:
                        errors[label] = "Frozen typed output differs."
                evidence[role] = rows
                excluded.update(errors)
            else:
                observed = {}
                for cell in cfg["cells"]:
                    label = cell["label"]
                    expected = frozen["observed"]["candidate"][label]
                    reference = args.reference / "candidate" / label / "result.arrow"
                    assert digest(reference) == expected["ipc_sha256"]
                    work = args.output / role / label
                    binary = directory / "execution"
                    row = read_export(binary, [*cells.PREFIX[cell["suite"]], "preflight",
                                      args.fixture / "delta-snapshot", work, cell["configuration"],
                                      cell["id"]], work, limit)
                    ipc = Path(row["ipc_path"])
                    assert ipc.resolve().is_relative_to(work.resolve())
                    result = read_export(binary, ["compare", reference, ipc], work / "compare", limit)
                    equal = result["equal"] and result["rows_compared"] == cell["expected_rows"] == row["rows"]
                    equal &= all(row[k] == expected[k] for k in ("arrow_types", "sql_schema", "output_partitions"))
                    try:
                        helper["require_same_source_io"](row["source_io"], expected["source_io"])
                    except AssertionError:
                        equal = False
                    if not equal:
                        for other in cfg["cells"]:
                            if other["id"] == cell["id"]:
                                excluded[other["label"]] = "Frozen rows, executed types or scan differ."
                    observed[label] = dict(equal=equal, rows=row["rows"], types=row["arrow_types"],
                                           reference=expected["ipc_sha256"], exported=digest(ipc))
                    ipc.unlink()
                evidence[role] = observed
    cells.write(args.output / "proof.json", dict(builds=builds, protocol_sha256=digest(args.protocol),
               observed=evidence, excluded=excluded))


def measure(args, cfg, paths, builds):
    proof = cells.read(args.proof / "proof.json")
    assert proof["builds"] == builds and proof["protocol_sha256"] == digest(args.protocol)
    failures = dict(proof["excluded"])
    visits = [("original", "measured")] + [(role, arm) for role in cfg["order"][1:] for arm in ("measured", "a", "b")]
    data = {"planning_delta": args.proof / "planning-delta", "snapshot": args.fixture / "delta-snapshot"}
    roots = ((args.output, "SESSION"), (args.fixture, "FIXTURE"), (BENCHES, "BENCHES"), (Path.home(), "LOCAL_ROOT"))
    records = defaultdict(lambda: defaultdict(list))
    count = cfg["samples"]
    with session(args.protocol) as host:
        args.output.mkdir()
        limit = time.monotonic() + cfg["session_seconds"]
        with archive(args.output / "samples.jsonl.gz") as stream:
            emit(stream, dict(kind="session", **host, builds=builds, protocol_sha256=digest(args.protocol),
                              proof_sha256=digest(args.proof / "proof.json")), roots)
            for block in range(1, 10):
                step = 1 if block % 2 else -1
                for cell in cfg["cells"][::step]:
                    label = cell["label"]
                    if label in failures:
                        continue
                    for role, arm in visits[::step]:
                        check_host()
                        if time.monotonic() >= limit:
                            failures[label] = "Session bound reached."
                            break
                        work = args.output / str(block) / label / role / arm
                        status, rows = cells.process(paths[role], cell, count, work, data, limit, block)
                        emit(stream, dict(kind="process", block=block, cell=cell, source=role, arm=arm,
                                          status=status, records=rows), roots)
                        if status != "ok":
                            failures[label] = f"Block {block} {role}/{arm}: {status}"
                            break
                        phases = PHASES if cfg["binary"] == "planning_attribution" else ("query_complete_ns",)
                        for phase in phases:
                            value = cells.metric({**cell, "metric": phase}, rows, count)
                            records[label + "/" + phase][role, arm].append(value)
                print(f"Statement history block {block}/9", flush=True)
    comparisons = {}
    for before, after in cfg["pairs"]:
        results = {}
        for label, values in records.items():
            if label.rsplit("/", 1)[0] in failures:
                continue
            arms = dict(before=values[before, "measured"], after=values[after, "measured"],
                        a=values[after, "a"], b=values[after, "b"])
            results[label] = {**paired(arms, 9), "arms": arms}
        comparisons[before + "-to-" + after] = results
    cells.write(args.output / "comparisons.json", {"pairs": comparisons, "excluded": failures})


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=("preflight", "measure"))
    for name in ("protocol", "binding", "fixture", "reference", "proof", "output"):
        parser.add_argument(name, type=lambda path: Path(path).resolve())
    args = parser.parse_args()
    cfg = cells.read(args.protocol)
    paths = {k: Path(v) for k, v in cells.read(args.binding).items()}
    builds = {role: source_receipt(path) for role, path in paths.items()}
    assert set(paths) == set(cfg["versions"]) == set(cfg["order"])
    assert all(v["source"] == cfg["versions"][k] for k, v in builds.items())
    assert all(all(v["overlays"][f] == h for f, h in cfg["drivers"].items()) for v in builds.values())
    assert all(digest(BENCHES / f) == h for f, h in cfg["inputs"].items())
    assert digest(args.fixture / "fixture-proof.json") == cfg["fixture_sha256"]
    (preflight if args.action == "preflight" else measure)(args, cfg, paths, builds)
