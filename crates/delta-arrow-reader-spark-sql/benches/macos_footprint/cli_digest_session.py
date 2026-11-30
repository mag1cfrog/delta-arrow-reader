"""Compare native CLI result publication and startup for the stock and linked graphs."""

import argparse
import gzip
import json
from pathlib import Path
import subprocess
import sys
from time import monotonic, monotonic_ns

sys.dont_write_bytecode = True

import startup
from clean import digest
from native import check_host, legacy_runner, session
from startup_trial import decisions


def read(path):
    return json.loads(path.read_bytes())


def commands(args, cfg, runner):
    inputs = args.output / "inputs"
    runner["MANIFEST"]["snapshot"] = str(args.fixture / "delta-snapshot")
    runner["write_query_inputs"](inputs)
    queries = Path(__file__).with_name("cli-artifact-queries.json")
    assert digest(queries) == cfg["queries_sha256"]
    query, = [q for q in read(queries)["queries"] if q["rows"] == 65536]
    sql = args.output / "artifact.sql"
    sql.write_text(query["sql"] + "\n")
    result = args.output / "result"
    proof = read(args.proof)
    assert proof["queries_sha256"] == digest(queries)
    assert len(proof["cases"]) == 6 and set(proof["same_graph"]) == {"stock", "linked"}
    assert all(len(g["cli_sha256"]) == 4 and len(g["cases"]) == 6 for g in proof["same_graph"].values())
    observed = {}
    cmds = {}
    hashes = set()
    for graph, sources in cfg["sources"].items():
        folder = args.output / graph
        folder.mkdir()
        specification = dict(sources=sources, startup_cases=["version", "trivial"],
                             process_seconds=cfg["process_seconds"])
        legacy, observed[graph] = startup.commands(
            runner, specification, inputs, args.builds / graph, folder,
        )
        for role, source in sources.items():
            release = args.builds / graph / role
            ordinary, timing = [release / f"dar-{kind}" for kind in ("original", "startup")]
            binding = read(release / "startup-receipt.json")
            assert binding["source"] == source
            assert binding["ordinary_sha256"] == digest(ordinary)
            assert binding["startup_sha256"] == digest(timing)
            hashes.update([binding["ordinary_sha256"], binding["startup_sha256"]])
            if graph == "linked":
                for binary in (ordinary, timing):
                    probe = subprocess.run([binary, "--spark-proof-1561"], capture_output=True, timeout=120)
                    assert probe.returncode == 0
            for case in cfg["cases"]:
                if case in legacy:
                    cmds[case, graph, role] = legacy[case][role]
                else:
                    fmt, publication = case.split("-")
                    cmd = [timing, "--diagnostics=json", "query", args.fixture / "delta-snapshot",
                           "--sql-file", sql, "--format", fmt, "--max-rows", "65536",
                           "--max-output-bytes", "67108864", "--output", result]
                    if publication == "manifest":
                        cmd.append("--manifest")
                    cmds[case, graph, role] = cmd
    assert hashes == set(proof["cli_sha256"])
    startup.save(args.output / "preflight.json", dict(startup=observed,
                 sources=cfg["sources"], artifact_proof_sha256=digest(args.proof),
                 sql_sha256=digest(sql), executable_sha256=sorted(hashes)))
    return cmds


def main():
    cli = argparse.ArgumentParser(description=__doc__)
    for name in ("protocol", "builds", "fixture", "proof", "output"):
        cli.add_argument(name, type=lambda p: Path(p).resolve())
    args = cli.parse_args()
    cfg = read(args.protocol)
    assert cfg["blocks"] == 9 and cfg["repeats"] == 3
    cases = cfg["cases"]
    assert cases == ["version", "trivial", "json-manifest", "json-plain", "arrow-manifest", "arrow-plain"]
    assert list(cfg["sources"]) == ["stock", "linked"]
    assert all(list(roles) == ["staging", "candidate"] for roles in cfg["sources"].values())
    expected = read(args.fixture / "fixture-proof.json")
    assert digest(args.fixture / "fixture-proof.json") == cfg["fixture_proof_sha256"]
    snapshot = args.fixture / "delta-snapshot"
    for file in expected["checks"]["files"]:
        assert digest(snapshot / file["path"]) == file["macos"]
    log = snapshot / "_delta_log/00000000000000000000.json"
    assert digest(log) == expected["checks"]["derived_delta_log_sha256"]["macos"]
    args.output.mkdir()
    result = args.output / "result"
    manifest = args.output / "result.manifest.json"
    samples = []
    with legacy_runner("footprint/native.py") as runner:
        cmds = commands(args, cfg, runner)
        with session(args.protocol) as machine, gzip.open(args.output / "samples.jsonl.gz", "xt") as raw:
            raw.write(json.dumps(dict(kind="session", **machine,
                                      proof_sha256=digest(args.output / "preflight.json"))) + "\n")
            deadline = monotonic() + cfg["max_seconds"]
            for block in range(1, cfg["blocks"] + 1):
                check_host()
                direction = 1 if block % 2 else -1
                for case in cases[::direction]:
                    for arm in startup.ARMS[::direction]:
                        for graph in list(cfg["sources"])[::direction]:
                            for role in list(cfg["sources"][graph])[::direction]:
                                for repeat in range(1, cfg["repeats"] + 1):
                                    bound = min(cfg["process_seconds"], deadline - monotonic())
                                    assert bound > 0
                                    start = monotonic_ns()
                                    r = subprocess.run(cmds[case, graph, role], stdout=subprocess.DEVNULL,
                                                       stderr=subprocess.PIPE, timeout=bound)
                                    elapsed = monotonic_ns() - start
                                    row = dict(kind="process", block=block, case=case, graph=graph,
                                               build=role, arm=arm, repeat=repeat,
                                               elapsed_ns=elapsed, exit_code=r.returncode)
                                    raw.write(json.dumps(row) + "\n")
                                    assert r.returncode == 0, (graph, role, case)
                                    runner["success_diagnostics"](r.stderr, "version" if case == "version" else "query")
                                    if case.endswith("-manifest"):
                                        manifest.unlink()
                                    if case.endswith(("-plain", "-manifest")):
                                        result.unlink()
                                    samples.append(row)
                raw.flush()
                print("Native CLI block", block, flush=True)
    comparisons = {}
    for graph in cfg["sources"]:
        local = [{**r, "build": "linked" if r["build"] == "staging" else "candidate"}
                 for r in samples if r["graph"] == graph]
        comparisons[graph] = decisions(local, ("linked", "candidate"), cases)
    startup.save(args.output / "decisions.json", comparisons)


if __name__ == "__main__":
    main()
