"""Locate a closing slowdown with source-pinned releases sharing one schedule."""

import argparse
from collections import defaultdict
from pathlib import Path
from types import SimpleNamespace
import sys
import time

sys.dont_write_bytecode = True
from isolate import PHASES, archive, cells, check_host, digest, emit, paired, preflight, session, source_receipt, specs
from native import BENCHES


def verify_inputs(cfg, binding):
    for file, expected in cfg["inputs"].items():
        assert digest(BENCHES / file) == expected
    builds = {}
    driver_files = ("benches/functions.rs", "benches/planning_attribution/driver.rs",
                    "benches/planning_attribution_fixture.rs", "benches/planning_attribution_entry.rs")
    assert cfg["blocks"] == 9 and set(binding) == set(cfg["versions"])
    for name, commit in cfg["versions"].items():
        release = binding[name]
        builds[name] = source_receipt(release["timing"])
        assert builds[name]["source"] == source_receipt(release["planning"])["source"] == commit
        assert all(field in builds[name]["overlays"] for field in driver_files)
    for field in driver_files:
        assert len({v["overlays"][field] for v in builds.values()}) == 1
    return builds


def prove(args, cfg, paths, builds):
    args.output.mkdir()
    baseline = cfg["order"][0]
    for name in cfg["order"][1:]:
        pair = SimpleNamespace(protocol=args.protocol, output=args.output / name)
        for side, source in (("original", baseline), ("final", name)):
            setattr(pair, side + "_planning", paths[source]["planning"])
            setattr(pair, side + "_proof", paths[source]["proof"])
        sources = {**cfg, "original": cfg["versions"][baseline], "final": cfg["versions"][name]}
        preflight(pair, sources, {"original": builds[baseline], "final": builds[name]})
        print(f"Typed comparison complete for {name}", flush=True)


def measure(args, cfg, paths, builds):
    baseline, *others = cfg["order"]
    proofs = {k: cells.read(args.proof / k / "proof.json") for k in others}
    failures = {}
    for name, proof in proofs.items():
        assert proof["protocol_sha256"] == digest(args.protocol)
        assert proof["builds"] == {"original": builds[baseline], "final": builds[name]}
        failures.update(proof["excluded"])
    visits = [(baseline, "measured")]
    for name in others:
        visits.extend((name, arm) for arm in ("measured", "a", "b"))
    cases = list(specs(cfg))
    assert len(cases) == len({cell["label"] for cell in cases})
    records = defaultdict(lambda: defaultdict(list))
    data = {"planning_delta": args.proof / others[0] / "planning-delta"}
    paths_out = ((args.output, "SESSION"), (BENCHES, "BENCHES"), (Path.home(), "LOCAL_ROOT"))
    with session(args.protocol) as host:
        args.output.mkdir()
        deadline = time.monotonic() + cfg["session_seconds"]
        with archive(args.output / "samples.jsonl.gz") as stream:
            emit(stream, {"kind": "session", **host, "builds": builds, "protocol_sha256": digest(args.protocol),
                          "proofs": {k: digest(args.proof / k / "proof.json") for k in others}})
            for block in range(1, 10):
                direction = 1 if block % 2 else -1
                for i, cell in enumerate(cases[::direction]):
                    label, count = cell["label"], cell["samples"]
                    if label in failures:
                        continue
                    for name, arm in visits[::direction]:
                        if time.monotonic() >= deadline:
                            failures[label] = "Session time bound reached."
                            break
                        check_host()
                        status, rows = cells.process(paths[name]["timing"], cell, count,
                            args.output / f"{block:02}-{i:03}-{name}-{arm}", data, deadline, block)
                        emit(stream, {"kind": "process", "block": block, "source": name, "arm": arm,
                                      "cell": cell, "status": status, "records": rows}, paths_out)
                        if status != "ok":
                            failures[label] = f"block {block} {name} {arm} {status}"
                            break
                        try:
                            if cell["suite"] == "functions":
                                mode = cell["configuration"]
                                owner, side = (others[0], "original") if name == baseline else (name, "final")
                                observed = proofs[owner]["functions"][cell["id"]][side]
                                target = observed["outcomes"].get(mode, observed["projections"][mode])
                                result, samples = cells.function_samples("functions", rows, cell, count)
                                assert result["types"] == target["types"]
                                assert all(s["output_rows"] == target["rows"] for s in samples)
                            phases = PHASES if cell["suite"] == "planning_attribution" else ("primary",)
                            for phase in phases:
                                spec = cell if phase == "primary" else {**cell, "metric": phase}
                                records[label, phase][name, arm].append(cells.metric(spec, rows, count))
                        except (AssertionError, ValueError, KeyError):
                            failures[label] = f"block {block} {name} {arm} failed retained samples"
                            break
                print(f"Timeline block {block}/9, {len(failures)} incomplete cells", flush=True)
    comparisons = {}
    for before, after in cfg["pairs"]:
        decisions = {}
        for (label, phase), result in records.items():
            if label in failures:
                continue
            arms = {"before": result[before, "measured"], "after": result[after, "measured"],
                    "a": result[after, "a"], "b": result[after, "b"]}
            decisions[label + "/" + phase] = {**paired(arms, 9), "arms": arms}
        comparisons[before + "-to-" + after] = decisions
    cells.write(args.output / "comparisons.json", {"pairs": comparisons, "excluded": failures})


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=("preflight", "measure"))
    for arg in ("protocol", "binding", "output"):
        parser.add_argument(arg, type=lambda p: Path(p).resolve())
    parser.add_argument("--proof", type=lambda p: Path(p).resolve())
    args = parser.parse_args()
    cfg = cells.read(args.protocol)
    paths = {k: {role: Path(p).resolve() for role, p in v.items()} for k, v in cells.read(args.binding).items()}
    builds = verify_inputs(cfg, paths)
    (prove if args.action == "preflight" else measure)(args, cfg, paths, builds)
