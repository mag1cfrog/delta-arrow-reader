"""Check a restricted function on the registered input before measuring its selected rows."""

import argparse
import gzip
import json
from pathlib import Path
import tempfile

from cells_linux import frozen
from linux_session import BENCHES, capture_samples, invoke, session
from native import safe_record
from paired_cells import check_receipt
from verify_sf1 import sha256


def check(args):
    config = frozen.read(args.protocol)
    receipt = check_receipt(args.release, config["source"])
    path = BENCHES / config["manifest"]
    assert sha256(path) == config["manifest_sha256"]
    case = config["id"]
    binary = args.release / "functions_restricted"
    args.output.mkdir(parents=True, exist_ok=False)
    with session(args.protocol) as host, gzip.open(args.output / "samples.jsonl.gz", "xt") as raw:
        def emit(record):
            raw.write(json.dumps(record, separators=(",", ":")) + "\n")
            raw.flush()
        emit({"host": host, "source": receipt["source"], "binary": receipt["binaries"][binary.name],
              "protocol_sha256": sha256(args.protocol)})
        with tempfile.TemporaryDirectory(dir=args.output) as scratch:
            work = Path(scratch)
            status, rows, _, _ = invoke(binary, ["preflight", path, case, work / "plans"], 300)
            assert status == "ok"
            proof, = rows
            expected = {r["configuration"]: r for r in proof["results"]}
            modes = ["native", "spark-off", "spark-on"]
            assert set(expected) == set(modes) and proof["input_rows"] == config["input_rows"]
            for mode in modes:
                row = expected[mode]
                assert row["status"] == "ok" and row["source_guard_rows"] == proof["input_rows"]
                assert row["rows"] == config["output_rows"] and row["types"] == expected["native"]["types"]
                if mode != "native":
                    assert row["comparison"]["equal"]
            emit({"id": case, "input_rows": proof["input_rows"], "output_rows": config["output_rows"],
                  "types": expected["native"]["types"]})
            ids = work / "selected.json"
            ids.write_text(json.dumps([case]))
            for mode in modes:
                def retain(name, status, rows, peak):
                    emit({"configuration": mode, "status": status, "peak_rss_bytes": peak,
                          "records": safe_record(rows, ((work, "CELL"), (BENCHES, "BENCHES")))})
                count = config["samples"]
                with capture_samples(retain):
                    status, rows, _, _ = invoke(binary, ["--macos-samples", count, "measure-set", path, ids, mode], 300)
                assert status == "ok"
                result, samples = frozen.function_samples("restricted", rows, {"id": case, "configuration": mode}, count)
                assert result["types"] == expected[mode]["types"] and result["process_peak_rss_bytes"] > 0
                for sample in samples:
                    assert (sample["input_rows"], sample["output_rows"]) == (proof["input_rows"], expected[mode]["rows"])
    print("restricted input check passed")


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    for field in ("protocol", "release", "output"):
        cli.add_argument(field, type=lambda p: Path(p).resolve())
    check(cli.parse_args())
