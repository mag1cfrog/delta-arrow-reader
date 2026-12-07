"""Compare logical VARIANT values after decoding each engine's physical representation."""

import argparse
from datetime import date, datetime
from decimal import Decimal
from functools import lru_cache
import hashlib
import json
from pathlib import Path
import re
import struct
import sys
from tempfile import TemporaryDirectory
import time

HERE = Path(__file__).resolve().parent
ROWS = 1_000_000
CASES = ("scalar.variant.parse_json", "scalar.variant.try_parse_json")
SQL_NULL = hashlib.sha256(b"sql-null").digest()

def tagged(value):
    if value is None:
        return ["null"]
    if isinstance(value, dict):
        return ["object", [[name, tagged(value[name])] for name in sorted(value)]]
    if isinstance(value, list):
        return ["array", [tagged(element) for element in value]]
    if isinstance(value, bool):
        return ["boolean", value]
    if isinstance(value, int):
        return ["integer", str(value)]
    if isinstance(value, float):
        return ["double", struct.pack(">d", value).hex()]
    if isinstance(value, Decimal):
        return ["decimal", str(value)]
    if isinstance(value, str):
        return ["string", value]
    if isinstance(value, bytes):
        return ["binary", value.hex()]
    if isinstance(value, datetime):
        return ["timestamp", value.isoformat()]
    if isinstance(value, date):
        return ["date", value.isoformat()]
    raise ValueError("Unsupported decoded VARIANT type")

@lru_cache(maxsize=16384)
def value_hash(value, metadata):
    from pyspark.sql.types import VariantVal

    payload = tagged(VariantVal(value, metadata).toPython())
    canonical = json.dumps(payload, ensure_ascii=False, separators=(",", ":")).encode()
    return hashlib.sha256(canonical).digest()

def hash_rows(rows):
    # The source supplies every integer ID from zero to 999,999 exactly once.
    seen = bytearray(ROWS)
    values = bytearray(32 * ROWS)
    nulls = 0
    for index, payload in rows:
        index = int(index)
        if not 0 <= index < ROWS or seen[index]:
            raise ValueError("Unexpected or duplicate input ID")
        seen[index] = 1
        if payload is None:
            nulls += 1
            digest = SQL_NULL
        else:
            digest = value_hash(*payload)
        values[32 * index:32 * (index + 1)] = digest
    if sum(seen) != ROWS:
        raise ValueError("Missing result rows")
    return dict(rows=ROWS, sql_nulls=nulls, logical_sha256=hashlib.sha256(values).hexdigest())

def capture(work):
    from pyspark.sql import SparkSession

    spark = (SparkSession.builder.master("local[2]").appName("ordinary-variant-values")
             .config("spark.ui.enabled", "false").config("spark.sql.session.timeZone", "UTC").getOrCreate())
    result = []
    try:
        assert spark.version == "4.2.0"
        for case in CASES:
            for ansi in (False, True):
                mode = "on" if ansi else "off"
                folder = work / "spark" / (case + "-" + mode)
                frame = spark.read.parquet(str(folder))
                assert [f.dataType.simpleString() for f in frame.schema] == ["bigint", "variant"]
                def decoded_rows():
                    for first in range(0, ROWS, 16384):
                        batch = frame.where((frame.id >= first) & (frame.id < first + 16384)).collect()
                        for index, value in batch:
                            yield index, None if value is None else (bytes(value.value), bytes(value.metadata))
                result.append(dict(id=case, ansi=ansi, **hash_rows(decoded_rows())))
    finally:
        spark.stop()
    return result

def stage(work, source):
    sys.dont_write_bytecode = True
    sys.path.insert(0, str(HERE.parents[1] / "macos_closing"))
    from function_proof import legacy_runner, observe

    manifest = HERE / "statements.json"
    cases = {r["id"]: r for r in json.loads(manifest.read_bytes())["functions"]}
    binary = work / "builds" / source / "proof/functions"
    receipt = json.loads(binary.with_name("receipt.json").read_bytes())
    assert receipt["source"] == source
    with binary.open("rb") as stream:
        assert hashlib.file_digest(stream, "sha256").hexdigest() == receipt["binaries"]["functions"]
    result = []
    with legacy_runner("functions/run.py") as runner:
        for case_id in CASES:
            with TemporaryDirectory(dir=work) as temp:
                output = Path(temp) / "proof"
                proof = observe(binary, cases[case_id], manifest, output, time.monotonic() + 320, runner)
                for ansi in (False, True):
                    mode = "spark-on" if ansi else "spark-off"
                    observed = proof["outcomes"][mode]
                    assert observed["status"] == "ok" and observed["input_rows"] == observed["rows"] == ROWS
                    id_type, variant_type = observed["types"]
                    assert id_type == "Int64" and '"variant"' in variant_type
                    fields = re.findall(r'Field \{ name: "(value|metadata)", data_type: Binary\b', variant_type)
                    assert set(fields) == {"value", "metadata"} and len(fields) == 2
                    def decoded_rows():
                        for row in json.loads((output / "plans" / (mode + ".rows.json")).read_bytes()):
                            index, parts = json.loads(row)
                            if parts is None:
                                yield index, None
                            else:
                                assert len(parts) == 2
                                yield index, (bytes.fromhex(parts[fields.index("value")]),
                                              bytes.fromhex(parts[fields.index("metadata")]))
                    result.append(dict(id=case_id, ansi=ansi, physical_rows_sha256=observed["rows_sha256"],
                                       **hash_rows(decoded_rows())))
    return result

if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("action", choices=("spark", "stage"))
    cli.add_argument("work", type=Path)
    cli.add_argument("output", type=Path)
    cli.add_argument("--source")
    args = cli.parse_args()
    if args.action == "stage" and not args.source:
        cli.error("A stage capture requires a source revision")
    rows = capture(args.work) if args.action == "spark" else stage(args.work, args.source)
    args.output.write_text(json.dumps(rows, sort_keys=True, indent=2) + "\n")
    print("Compared", len(rows), "complete VARIANT outputs.")
