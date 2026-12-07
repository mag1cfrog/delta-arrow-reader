"""Capture small documented calls in both ANSI modes using Spark 4.2.0."""

import base64
import datetime
import decimal
import json
from pathlib import Path
import sys

from signatures import resolved
from pyspark.sql import SparkSession
from pyspark.sql.types import ArrayType, BinaryType, MapType, StructType


def value(v, typ):
    if v is None:
        return None
    if isinstance(typ, StructType):
        return [value(x, f.dataType) for x, f in zip(v, typ.fields, strict=True)]
    if isinstance(typ, MapType):
        pairs = [[value(k, typ.keyType), value(x, typ.valueType)] for k, x in v.items()]
        return sorted(pairs, key=lambda x: json.dumps(x[0], sort_keys=True))
    if isinstance(typ, ArrayType):
        return [value(x, typ.elementType) for x in v]
    if isinstance(typ, BinaryType):
        return base64.b64encode(v).decode("ascii")
    if isinstance(v, datetime.timedelta):
        return (v.days * 86400 + v.seconds) * 1000000 + v.microseconds
    if isinstance(v, (datetime.datetime, datetime.date, datetime.time)):
        return v.isoformat()
    if isinstance(v, decimal.Decimal):
        return str(v)
    if isinstance(v, float):
        return v.hex()
    if isinstance(v, (int, str, bool)):
        return v
    if hasattr(v, "toJson"):
        return json.loads(v.toJson())
    raise TypeError("No ordinary value comparator for this type")


def main(root, time_enabled=False):
    spark = (
        SparkSession.builder.master("local[1]")
        .appName("ordinary-registry-results")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "1")
        .getOrCreate()
    )
    try:
        assert spark.version == "4.2.0"
        if time_enabled:
            spark.conf.set("spark.sql.timeType.enabled", "true")
            primary = list(
                map(json.loads, (root / "reference.jsonl").read_bytes().splitlines())
            )
            selected = {
                (x["id"], x["ansi"])
                for x in primary
                if x.get("condition") == "UNSUPPORTED_TIME_TYPE"
            }
        catalog = json.loads((root / "catalog.json").read_bytes())
        queries = json.loads((root / "queries.json").read_bytes())
        with (
            root / ("time-reference.jsonl" if time_enabled else "reference.jsonl")
        ).open("w") as out:
            for ansi in (False, True):
                spark.conf.set("spark.sql.ansi.enabled", str(ansi).lower())
                for q in queries:
                    if time_enabled and (q["id"], ansi) not in selected:
                        continue
                    r = dict(id=q["id"], ansi=ansi)
                    try:
                        df = spark.sql(q["sql"])
                        name = q["registration"].split(".")[-1]
                        r["resolved"] = resolved(df, name, catalog[name])
                        raw_schema = json.loads(df._jdf.schema().json())
                        r["types"] = [f["type"] for f in raw_schema["fields"]]
                        try:
                            schema = df.schema
                            records = df.take(65)
                        except Exception as problem:
                            if "NOT_IMPLEMENTED" not in str(
                                problem
                            ) and "UNSUPPORTED_TIME_TYPE" not in str(problem):
                                raise
                            names = ["c" + str(i) for i in range(len(r["types"]))]
                            frame = df.toDF(*names)
                            raw = frame._jdf.toJSON().takeAsList(65)
                            r["json_rows"] = [
                                [json.loads(x).get(c) for c in names] for x in raw
                            ]
                            r["status"] = (
                                "spark_json_encoding"
                                if len(raw) <= 64
                                else "outside_row_bound"
                            )
                            out.write(json.dumps(r, allow_nan=False) + "\n")
                            out.flush()
                            continue
                        if len(records) > 64:
                            r["status"] = "outside_row_bound"
                        else:
                            r["rows"] = [
                                [
                                    value(x, f.dataType)
                                    for x, f in zip(row, schema.fields, strict=True)
                                ]
                                for row in records
                            ]
                            r["status"] = "ok"
                    except Exception as exc:
                        cond = getattr(exc, "getCondition", None)
                        r["status"] = "error"
                        r["condition"] = (cond() if cond else None) or type(
                            exc
                        ).__name__
                    out.write(json.dumps(r, allow_nan=False) + "\n")
                    out.flush()
    finally:
        spark.stop()


if __name__ == "__main__":
    main(Path(sys.argv[1]), sys.argv[2:] == ["--time-enabled"])
