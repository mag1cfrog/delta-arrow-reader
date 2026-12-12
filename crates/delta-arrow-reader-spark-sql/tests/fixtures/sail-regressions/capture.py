"""Capture ordered rows and executed types on Apache Spark 4.2.0."""
import datetime
import decimal
import json
import math
from pathlib import Path
import struct
import sys

from pyspark.errors import PySparkException
from pyspark.sql import SparkSession


def encode(value, kind):
    if value is None:
        return None
    if isinstance(kind, dict):
        if kind["type"] == "array":
            return [encode(v, kind["elementType"]) for v in value]
        if kind["type"] == "struct":
            return [encode(v, f["type"]) for v, f in zip(value, kind["fields"], strict=True)]
        if kind["type"] == "map":
            items = value.items() if isinstance(value, dict) else value
            return [[encode(k, kind["keyType"]), encode(v, kind["valueType"])] for k, v in items]
    if isinstance(value, datetime.datetime):
        if kind == "timestamp":
            return value.astimezone(datetime.timezone.utc).isoformat().replace("+00:00", "Z")
        return str(value)
    if isinstance(value, decimal.Decimal):
        return format(value, "f")
    if isinstance(value, float):
        if math.isnan(value):
            return "nan"
        return struct.pack(">f" if kind == "float" else ">d", value).hex()
    if isinstance(value, bool):
        return str(value).lower()
    return str(value)


def result(schema, data, ordered):
    rows = [[encode(v, f["type"]) for v, f in zip(row, schema["fields"], strict=True)] for row in data]
    if not ordered:
        rows.sort(key=lambda row: json.dumps(row, separators=(",", ":"), ensure_ascii=False))
    return dict(schema=schema, rows=rows)


def main():
    spark = (SparkSession.builder.master("local[1]")
             .config("spark.ui.enabled", "false")
             .config("spark.sql.shuffle.partitions", "1")
             .config("spark.sql.session.timeZone", "UTC").getOrCreate())
    try:
        assert spark.version == "4.2.0"
        for path in map(Path, sys.argv[1:]):
            cases = []
            for ansi in (False, True):
                spark.conf.set("spark.sql.ansi.enabled", str(ansi).lower())
                for query in json.loads(path.read_text()):
                    case = dict(id=query["id"], ansi=ansi)
                    try:
                        frame = spark.sql(query["sql"])
                        data = frame.collect()
                        schema = json.loads(frame._jdf.queryExecution().executedPlan().schema().json())
                        case.update(result(schema, data, query["ordered"]))
                    except PySparkException as exc:
                        assert exc.getCondition()
                        case["condition"] = exc.getCondition()
                    cases.append(case)
            output = dict(spark_version=spark.version, timezone="UTC", cases=cases)
            path.with_suffix("").with_suffix(".spark.json").write_text(json.dumps(output, indent=2) + "\n")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
