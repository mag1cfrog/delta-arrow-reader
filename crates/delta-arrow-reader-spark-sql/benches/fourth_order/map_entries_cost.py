"""Time the corrected MAP_ENTRIES SQL and its native reference."""
import argparse
import json
from pathlib import Path
import sys
import time

sys.dont_write_bytecode = True
BENCH = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(BENCH / "macos_closing"))
from function_proof import build, cells, legacy_runner, observe
from statements import archive, check_host, emit, paired, session, source_receipt


def run(args):
    config = json.loads(args.protocol.read_bytes())
    release = source_receipt(args.release)
    proof = source_receipt(args.proof)
    assert release["source"] == proof["source"] == config["source"]
    assert build.digest(args.release / "functions") == release["binaries"]["functions"]
    assert build.digest(args.proof / "functions") == proof["binaries"]["functions"]
    assert release["overlays"]["benches/functions.rs"] == config["overlay_sha256"]
    manifest = BENCH / "functions/manifest.json"
    assert build.digest(manifest) == config["manifest_sha256"]
    case, = (c for c in json.loads(manifest.read_bytes())["functions"] if c["id"] == config["case"])
    args.output.mkdir()
    with legacy_runner("functions/run.py") as runner:
        reference = observe(args.proof / "functions", case, manifest, args.output / "preflight",
                            time.monotonic() + 600, runner)
    cells.write(args.output / "typed.json", reference)
    assert reference["eligibility"]["status"] in ("eligible", "same_verified")
    outcomes = reference["outcomes"]
    for mode in ("spark-off", "spark-on"):
        assert outcomes[mode] == outcomes["native"]
    order = ["native", "spark-off", "spark-on", "a", "b"]
    series = {arm: [] for arm in order}
    with session(args.protocol) as host, archive(args.output / "samples.jsonl.gz") as stream:
        emit(stream, {"kind": "session", **host, "build": release, "proof": proof,
                      "protocol_sha256": build.digest(args.protocol)})
        deadline = time.monotonic() + config["session_seconds"]
        for block in range(1, config["blocks"] + 1):
            for arm in order if block % 2 else reversed(order):
                check_host()
                mode = "native" if arm in ("a", "b") else arm
                cell = {"suite": "functions", "id": config["case"], "configuration": mode,
                        "process_timeout_seconds": config["process_seconds"]}
                status, records = cells.process(args.release, cell, config["samples"],
                                                args.output / f"{block:02}-{arm}", {}, deadline, block)
                emit(stream, {"kind": "process", "block": block, "arm": arm, "cell": cell,
                              "status": status, "records": records},
                     ((args.output, "SESSION"), (BENCH, "BENCHES"), (Path.home(), "LOCAL_ROOT")))
                if status != "ok":
                    continue
                row, samples = cells.function_samples("functions", records, cell, config["samples"])
                assert row["types"] == outcomes[mode]["types"]
                assert all(s["output_rows"] == outcomes[mode]["rows"] for s in samples)
                series[arm].append(cells.metric(cell, records, config["samples"]))
    results = {}
    for mode in ("spark-off", "spark-on"):
        arms = {"before": series["native"], "after": series[mode], "a": series["a"], "b": series["b"]}
        if all(len(s) == config["blocks"] for s in arms.values()):
            results[mode] = paired(arms, config["blocks"])
        else:
            results[mode] = {"decision": "untimable"}
    cells.write(args.output / "comparisons.json", {"arms": series, "comparisons": results})


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("protocol", "release", "proof", "output"):
        parser.add_argument(name, type=lambda p: Path(p).resolve())
    run(parser.parse_args())
