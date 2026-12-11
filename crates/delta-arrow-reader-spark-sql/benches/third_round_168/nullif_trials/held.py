"""Retest the four independent archived NULLIF candidates on the fixed schedule."""

import argparse
from datetime import datetime, timezone
import gzip
import json
from pathlib import Path
import sys
import tempfile
import threading
import time
from types import SimpleNamespace
from unittest.mock import patch

sys.dont_write_bytecode = True
import pair

from native import archive, check_host, emit, legacy_runner, paired, session

legacy = pair.legacy
build = pair.build
cells = pair.cells
MODES = legacy.MODES
FUNCTION = "scalar.conditional.nullif"
STAT_KEYS = ("rows", "input_batches", "output_batches", "plan_partitions",
             "executed_schemas", "executed_types", "physical_schema")


def releases(args, cfg):
    roles = {"staging": cfg["staging"], **cfg["variants"]}
    receipts = {role: pair.baseline.source_receipt(args.release_root / role) for role in roles}
    for role, source in roles.items():
        assert receipts[role]["source"] == source
        assert set(receipts[role]["binaries"]) == set(legacy.profile.TARGETS)
        assert receipts[role]["overlays"] == receipts["staging"]["overlays"]
    return receipts


def build_all(args, cfg):
    for role, source in cfg["variants"].items():
        options = SimpleNamespace(binaries=args.release_root / "staging",
                                  candidate=args.release_root / role,
                                  scratch=args.scratch, target=args.target)
        with patch.object(build, "SAMPLES", build.SAMPLES):
            pair.make_builds(options, {"staging": cfg["staging"], "candidate": source})
        print("Held release ready", role, flush=True)


def preflight(args, cfg, stamps):
    args.output.mkdir()
    typed = {}
    general = {}
    eligible = {}
    paths = {}
    for role in stamps:
        root = args.output / role
        root.mkdir()
        binaries = args.release_root / role
        failures = legacy.preflight.nullif(binaries, root / "nullif", None)
        assert not failures, f"NULLIF fixture differs in {role}: {sorted(failures)}"
        eligibility = cells.read(root / "nullif/eligibility.json")
        assert eligibility["binary_sha256"] == stamps[role]["binaries"]["nullif_620"]
        assert not eligibility["excluded"] and len(eligibility["sets"]) == 72
        eligible[role] = eligibility["sets"]
        with gzip.open(root / "nullif/full.jsonl.gz", "rt") as stream:
            typed[role] = {(r["id"],r["configuration"]): r for line in stream
                           if (r := json.loads(line)).get("kind") == "preflight"}
        assert len(typed[role]) == 216
        assert not legacy.preflight.function_variants(binaries, root / "functions", [
            {"suite": "functions", "id": FUNCTION, "function_manifest": "functions/manifest.json"},
        ])
        folder = root / "functions" / FUNCTION / "plans"
        general[role] = {mode: (folder / f"{mode}.plan").read_text() for mode in MODES}
        paths[role] = root

    deadline = time.monotonic() + cfg["proof_seconds"]
    output = args.output / "typed-comparisons"
    output.mkdir()
    proof = {}
    comparisons = {}
    with legacy_runner("nullif_620/run.py") as runner:
        runner["check_space"].__globals__["EVIDENCE"] = output
        for role in cfg["variants"]:
            assert eligible["staging"] == eligible[role] and general["staging"] == general[role]
            changes = {}
            matched = []
            binary = args.release_root / role / "nullif_620"
            for (case, mode), before in typed["staging"].items():
                after = typed[role][case, mode]
                check = runner["compare"](binary, before["ipc_path"], after["ipc_path"],
                                          output / f"{role}-{case}-{mode}", deadline)
                assert check["equal"] and all(before[k] == after[k] for k in STAT_KEYS), (role, case, mode)
                matched.append({"case":case, "mode":mode, "rows":before["rows"],
                                "schema":check["right_schema"],
                                "staging_ipc_sha256":build.digest(Path(before["ipc_path"])),
                                "candidate_ipc_sha256":build.digest(Path(after["ipc_path"]))})
                name = f"nullif/ipc/{case}-{mode}.plan.txt"
                old_plan = (paths["staging"] / name).read_text()
                new_plan = (paths[role] / name).read_text()
                if old_plan != new_plan:
                    assert mode.startswith("spark-") and case in cfg["admitted_plan_changes"][role], (role, case, mode)
                    changes[f"{case}/{mode}"] = {"before":old_plan, "after":new_plan}
            proof[role] = matched
            comparisons[role] = changes
            print("Typed comparison", role, len(matched), "physical trace changes", len(changes), flush=True)
    cells.write(args.output / "proof.json", {
        "protocol_sha256": build.digest(args.protocol), "releases":stamps,
        "typed_checks":proof,"physical_traces":comparisons,"general_plans":general,
    })


def measure(args, cfg, stamps):
    proof = cells.read(args.proof)
    assert proof["protocol_sha256"] == build.digest(args.protocol) and proof["releases"] == stamps
    assert all(len(checks)==216 for checks in proof["typed_checks"].values())
    specs = pair.schedule(cfg)
    arms = ("before", *cfg["variants"], "a", "b")
    releases = {a: args.release_root / (a if a in cfg["variants"] else "staging") for a in arms}
    results = {cell["label"]: {arm: [] for arm in arms} for cell in specs}
    eligibility = args.proof.parent / "staging/nullif/eligibility.json"
    assert cells.read(eligibility)["binary_sha256"] == stamps["staging"]["binaries"]["nullif_620"]
    resources = {"nullif_eligible": eligibility}
    args.output.mkdir()
    raw = args.output / "samples.jsonl.gz"
    first = pair.power()
    assert all(first.values())
    start = datetime.now(timezone.utc)
    deadline = time.monotonic() + cfg["cell_session_seconds"]
    stop = threading.Event()
    changes = []

    def watch():
        while not stop.wait(2):
            try:
                state = pair.power()
            except (OSError,RuntimeError):
                state = {"readable":False}
            if not all(state.values()):
                changes.append({"at":datetime.now(timezone.utc).isoformat(), "state":state})
                return

    monitor = threading.Thread(target=watch)
    outcome = "incomplete"
    complete_processes = samples = 0
    try:
        with session(args.protocol) as host, archive(raw) as stream:
            monitor.start()
            emit(stream,{"kind":"session",**host,"releases":stamps,"blocks":cfg["blocks"],"arms":arms,
                         "expected_processes":len(specs)*len(arms)*cfg["blocks"],
                         "expected_samples":sum(spec["retained"] for spec in specs)*len(arms)*cfg["blocks"],
                         "proof_sha256":build.digest(args.proof)})
            for block in range(1, cfg["blocks"] + 1):
                direction = 1 if block % 2 else -1
                for spec in specs[::direction]:
                    for arm in arms[::direction]:
                        assert not changes, "power, lid or High Power mode changed"
                        check_host()
                        count = spec["retained"]
                        with tempfile.TemporaryDirectory(dir=args.output) as scratch:
                            status, records=cells.process(releases[arm],spec,count,Path(scratch)/"run",
                                                          resources,deadline,block)
                            emit(stream,{"kind":"process","block":block,"arm":arm,"cell":spec,
                                         "status":status,"samples_per_process":count,"records":records},
                                 ((Path(scratch),"PROCESS"),(eligibility.parent,"PROOF")))
                        if spec["suite"] == "nullif_620":
                            retained = sum(row.get("kind") == "sample" for row in records)
                        else:
                            retained = max((len(row["samples"]) for row in records if "samples" in row), default=0)
                        samples += retained
                        assert status == "ok" and retained == count, (spec["label"], arm, status)
                        results[spec["label"]][arm].append(cells.metric(spec, records, count))
                        complete_processes += 1
                print(f"Held NULLIF block {block}/{cfg['blocks']}",flush=True)
        outcome = "complete"
    finally:
        stop.set()
        if monitor.ident is not None:
            monitor.join()
        last=pair.power()
        end=datetime.now(timezone.utc)
        events = changes + pair.history(start, end)
        if events or not all(last.values()):
            outcome = "invalid_power"
        cells.write(args.output/"receipt.json",
                    {"status":outcome,"processes":complete_processes,"samples":samples,
                     "initial":first,"final":last,"started":start.isoformat(),"ended":end.isoformat(),
                     "events":events,"samples_sha256":build.digest(raw) if raw.exists() else None})
    assert outcome == "complete", outcome
    verdicts = {role: {} for role in cfg["variants"]}
    for label, values in results.items():
        for role in verdicts:
            verdicts[role][label] = paired(
                {"before":values["before"],"after":values[role],"a":values["a"],"b":values["b"]},
                cfg["blocks"])
    cells.write(args.output/"comparisons.json",verdicts)


def main():
    cli = argparse.ArgumentParser(description=__doc__)
    subparsers=cli.add_subparsers(dest="action",required=True)
    for action, names in (("build",("scratch","target")),("proof",("output",)),
                          ("measure",("proof","output"))):
        p=subparsers.add_parser(action)
        for name in ("protocol","release_root",*names):
            p.add_argument(name,type=lambda x:Path(x).resolve())
    args = cli.parse_args()
    cfg = cells.read(args.protocol)
    assert cfg["runner_sha256"]==build.digest(Path(__file__))
    assert cfg["floor_sha256"]==build.digest(pair.FLOOR)
    if args.action=="build":
        build_all(args,cfg)
    elif args.action=="proof":
        preflight(args,cfg,releases(args,cfg))
    else:
        measure(args,cfg,releases(args,cfg))


if __name__=="__main__":
    main()
