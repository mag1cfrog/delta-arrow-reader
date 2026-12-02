"""Decide a preregistered string candidate using native and both Spark configurations."""
import argparse
from pathlib import Path
import sys
import time

sys.dont_write_bytecode = True
from string_session import BENCHES, MODES, archive, build, cells, check_host, emit, preflight, session
from statements import paired


def check_binaries(directory, source, targets):
    receipt = cells.read(directory / "receipt.json")
    assert receipt["source"] == source
    assert all(build.digest(directory / target) == receipt["binaries"][target] for target in targets)
    return {target: receipt["binaries"][target] for target in targets}


def prove(args, cfg):
    # Use the candidate's full-row driver for scalar exports and its ordinary
    # executable for SF1. The source and hashes of both are checked in main.
    driver = args.output.with_name(args.output.name + "-drivers")
    driver.mkdir()
    (driver / "functions").symlink_to(args.candidate_proof / "functions")
    (driver / "execution").symlink_to(args.candidate / "execution")
    args.profile = driver
    preflight(args, cfg)
    evidence = cells.read(args.output / "eligibility.json")
    evidence["candidate"] = cfg["candidate"]
    cells.write(args.output / "eligibility.json", evidence)


def measure(args, cfg, binaries):
    evidence = cells.read(args.eligibility)
    assert (evidence["source"], evidence["candidate"]) == (cfg["source"], cfg["candidate"])
    tasks = [(suite, case, mode) for suite in ("strings", "functions")
             for case in cfg[suite] if evidence["cases"][case]["eligible"] for mode in MODES]
    args.output.mkdir()
    sets = {}
    roots = ((args.output, "SESSION"), (args.fixture, "FIXTURE"), (BENCHES, "BENCHES"),
             (Path.home(), "LOCAL_ROOT"))
    deadline = time.monotonic() + cfg["session_seconds"]
    with session(args.protocol) as host, archive(args.output / "samples.jsonl.gz") as raw:
        emit(raw, {"kind": "session", **host, "binaries": binaries, "protocol_sha256": build.digest(args.protocol),
                   "proof_sha256": build.digest(args.eligibility)}, roots)
        for block in range(1, cfg["blocks"] + 1):
            order = 1 if block % 2 else -1
            for suite, case, mode in tasks[::order]:
                cell = {"suite": suite, "id": case, "configuration": mode,
                        "process_timeout_seconds": cfg["process_seconds"]}
                values = sets.setdefault(f"{case}/{mode}", {})
                for arm in ("before", "after", "a", "b")[::order]:
                    check_host()
                    work = args.output / str(block) / case / mode / arm
                    directory = args.candidate if arm == "after" else args.ordinary
                    status, records = cells.process(directory, cell, cfg["samples"], work,
                                                    {"snapshot": args.fixture / "delta-snapshot"}, deadline, block)
                    emit(raw, {"kind": "process", "block": block, "arm": arm, "cell": cell,
                               "status": status, "records": records}, roots)
                    if status != "ok":
                        raise ValueError(f"process failed on {case}/{mode}/{arm}: {status}")
                    value = cells.metric(cell, records, cfg["samples"])
                    values.setdefault(arm, []).append(value)
            print(f"Candidate block {block}/{cfg['blocks']}", flush=True)
    result = {case: paired(values, cfg["blocks"]) for case, values in sets.items()}
    cells.write(args.output / "comparisons.json", {"series": sets, "comparisons": result})


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("action", choices=("preflight", "measure"))
    for name in ("protocol", "ordinary", "candidate", "proof", "candidate_proof",
                 "fixture", "reference", "eligibility", "output"):
        cli.add_argument(name, type=lambda v: Path(v).resolve())
    args = cli.parse_args()
    cfg = cells.read(args.protocol)
    assert args.protocol.read_text().strip() == build.git(
        BENCHES, "show", f"HEAD:{args.protocol.relative_to(BENCHES.parents[2])}")
    assert all(build.digest(BENCHES / path) == digest for path, digest in cfg["inputs"].items())
    binaries = {}
    for role in ("ordinary", "candidate", "proof", "candidate_proof"):
        source = cfg["candidate"] if role.startswith("candidate") else cfg["source"]
        targets = ["functions"] if role.endswith("proof") else ["functions", "execution"]
        binaries[role] = check_binaries(getattr(args, role), source, targets)
    if args.action == "preflight":
        prove(args, cfg)
    else:
        measure(args, cfg, binaries)
