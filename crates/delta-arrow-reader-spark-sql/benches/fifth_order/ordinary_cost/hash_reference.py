"""Hash Spark's complete results in the format used by the function proof driver."""

import argparse
import gzip
import hashlib
import json
from pathlib import Path
import subprocess

import pyarrow.parquet as pq

def digest(path):
    with path.open("rb") as source:
        return hashlib.file_digest(source, "sha256").hexdigest()

def main():
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("work", type=Path)
    cli.add_argument("encoder", type=Path)
    cli.add_argument("output", type=Path)
    args = cli.parse_args()
    root = args.work.resolve() / "spark"
    encoder = args.encoder.resolve()
    cached = {}
    references = []
    cases = json.loads((Path(__file__).with_name("statements.json")).read_bytes())["functions"]
    for case in cases:
        for ansi in (False, True):
            label = f"{case['id']}-{'on' if ansi else 'off'}"
            receipt = json.loads((root / (label + ".json")).read_bytes())
            assert receipt["id"] == case["id"] and receipt["ansi"] == ansi
            if receipt["status"] == "ok":
                directory = root / label
                parts = sorted(directory.glob("*.parquet"))
                identity = tuple(sorted(digest(p) for p in parts))
                assert identity
                if identity not in cached:
                    export = directory / "spark.rows.json"
                    if export.exists():
                        raise SystemExit("An earlier row export needs inspection")
                    with open("/dev/null", "wb") as quiet:
                        run = subprocess.run([encoder, "--exact", "encode_spark_result"],
                                             cwd=directory, stdout=quiet, stderr=quiet)
                    if run.returncode:
                        raise SystemExit(f"Spark row encoding failed for {label}")
                    try:
                        cached[identity] = digest(export)
                    finally:
                        export.unlink()
                receipt["rows"] = sum(pq.ParquetFile(p).metadata.num_rows for p in parts)
                receipt["rows_sha256"] = cached[identity]
            references.append(receipt)
    raw = (json.dumps(references, sort_keys=True, separators=(",", ":")) + "\n").encode()
    args.output.write_bytes(gzip.compress(raw, mtime=0))
    print("Encoded", len(references), "Spark observations.")

if __name__ == "__main__":
    main()
