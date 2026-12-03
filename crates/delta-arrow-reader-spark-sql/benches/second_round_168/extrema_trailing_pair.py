"""Check full window outputs and time the two ordinary releases in alternating blocks."""

import argparse
import gzip
import hashlib
import json
import sys
import time
from pathlib import Path
from tempfile import TemporaryDirectory

import extrema_group_b as attribution
from native import archive, call, check_host, emit, paired, session

BENCHES = attribution.BENCHES
cells = attribution.cells
digest = attribution.build.digest
MODES = ("spark-off", "spark-on")


def check_results(args, config, builds, cases):
    oracle = cells.read(BENCHES / "reports/second-round-1414-spark42.json")
    oracle_rows = {(s["case"], s["ansi"]): s for s in oracle["comparisons"]}
    expected_digests = {}
    with gzip.open(BENCHES / "reports/closing-168-macos-function-proof.jsonl.gz") as old:
        for line in old:
            record = json.loads(line)
            if record["id"] in config["scales"]:
                expected_digests[record["id"]] = record["final"]["outcomes"]
    checks, excluded = [], set()
    args.output.mkdir()
    for case in cases:
        name = case["id"]
        for role, release in (("before", args.before), ("after", args.after)):
            with TemporaryDirectory(dir=args.output) as temp:
                work = Path(temp) / "preflight"
                status, records = call(release / "functions", ["preflight", args.manifest, name, work / "plans"], work, 300)
                assert status == "ok" and len(records) == 1
                for mode in mode_list(name, config):
                    outcome, = [x for x in records[0]["results"] if x["configuration"] == mode]
                    check = dict(case=name, release=role, mode=mode, status=outcome["status"], equal=False)
                    if outcome["status"] == "ok":
                        path = work / "plans" / (mode + ".rows.json")
                        if name in expected_digests:
                            ref = expected_digests[name][mode]
                            expected, actual = ref["rows_sha256"], digest(path)
                        else:
                            fn = config["oracle_cases"][name]
                            ref = oracle_rows[fn, "true" if mode == "spark-on" else "false"]
                            expected = ref["result_sha256"]
                            raw = gzip.decompress((BENCHES / "reports" / ref["file"]).read_bytes())
                            assert hashlib.sha256(raw).hexdigest() == expected
                            packed, seen = bytearray(len(raw)), bytearray(len(raw))
                            valid = True
                            for encoded in cells.read(path):
                                idx, value = json.loads(encoded)
                                idx = int(idx)
                                if not 0 <= idx < len(raw) or seen[idx] or value is not None and not -15 <= int(value) <= 15:
                                    valid = False
                                    break
                                packed[idx] = 128 if value is None else int(value) % 256
                                seen[idx] = 1
                            actual = hashlib.sha256(packed).hexdigest() if valid and all(seen) else None
                        check.update(expected=expected, actual=actual, types=outcome["types"],
                                     rows=outcome["rows"], read_rows=outcome["source_guard_rows"],
                                     equal=expected == actual and outcome["types"] == ["Int64", "Int64"]
                                     and outcome["rows"] == outcome["source_guard_rows"] == records[0]["input_rows"] == 1_000_000)
                    checks.append(check)
                    if not check["equal"]:
                        excluded.add(name)
    cells.write(args.output / "proof.json", dict(protocol_sha256=digest(args.protocol), builds=builds,
                                                checks=checks, excluded=sorted(excluded)))


def mode_list(name, config):
    return ("native", *MODES) if name in config["scales"] else MODES


def measure(args, config, builds, cases):
    evidence = cells.read(args.proof)
    assert evidence["builds"] == builds and evidence["protocol_sha256"] == digest(args.protocol)
    tasks = [(case["id"], mode) for case in cases if case["id"] not in evidence["excluded"]
             for mode in mode_list(case["id"], config)]
    args.output.mkdir()
    roots = ((args.output, "SESSION"), (BENCHES, "BENCHES"), (Path.home(), "LOCAL_ROOT"))
    values = {}
    deadline = time.monotonic() + config["session_seconds"]
    with session(args.protocol) as host, archive(args.output / "samples.jsonl.gz") as raw:
        emit(raw, dict(kind="session", **host, builds=builds, proof_sha256=digest(args.proof)), roots)
        for block in range(1, config["blocks"] + 1):
            stride = 1 if block % 2 else -1
            for name, mode in tasks[::stride]:
                cell = dict(suite="functions", id=name, configuration=mode, function_manifest=config["manifest"],
                            process_timeout_seconds=config["process_seconds"])
                series = values.setdefault(name + "/" + mode, {})
                for arm in ("before", "after", "a", "b")[::stride]:
                    check_host()
                    release = args.after if arm == "after" else args.before
                    destination = args.output / str(block) / name / mode / arm
                    status, rows = cells.process(release, cell, config["samples"], destination, {}, deadline, block)
                    emit(raw, dict(kind="process", block=block, arm=arm, cell=cell, status=status, records=rows), roots)
                    assert status == "ok"
                    _, samples = cells.function_samples("functions", rows, cell, config["samples"])
                    assert all(s["input_rows"] == s["output_rows"] == 1_000_000 for s in samples)
                    series.setdefault(arm, []).append(cells.metric(cell, rows, config["samples"]))
            print(f"Trailing extrema block {block}/{config['blocks']}", flush=True)
    cells.write(args.output / "comparisons.json", {name: paired(series, config["blocks"]) for name, series in values.items()})


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("action", choices=("check", "measure"))
    for arg in ("protocol", "before", "after", "proof", "output"):
        cli.add_argument(arg, type=lambda path: Path(path).resolve())
    args = cli.parse_args()
    config = cells.read(args.protocol)
    assert config["blocks"] == 9 and config["samples"] == cells.read(attribution.frozen.SCHEDULE)["samples"]["functions"]
    args.manifest = BENCHES / config["manifest"]
    assert digest(args.manifest) == config["manifest_sha256"]
    cases = cells.read(args.manifest)["functions"]
    builds = {role: attribution.source_receipt(folder) for role, folder in (("before", args.before), ("after", args.after))}
    for role, receipt in builds.items():
        assert receipt["role"] == "ordinary" and receipt["source"] == config[role]
        assert receipt["extrema_driver"] == digest(Path(attribution.__file__))
    if args.action == "check":
        check_results(args, config, builds, cases)
    else:
        measure(args, config, builds, cases)
