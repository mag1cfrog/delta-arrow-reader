"""Capture rows and the complete executed field tree on Spark 4.2.0."""
import argparse
import gzip
import json
from pathlib import Path
import sys

from pyspark.errors import PySparkException
from pyspark.sql import SparkSession
from pyspark.sql.types import ArrayType, MapType, StructType, VariantType

import family
import nested_family


def encode(v, t):
    if v is None:
        return None
    if isinstance(t, StructType):
        return [encode(x, f.dataType) for x, f in zip(v, t.fields, strict=True)]
    if isinstance(t, ArrayType):
        return [encode(x, t.elementType) for x in v]
    if isinstance(t, MapType):
        return [[encode(k, t.keyType), encode(x, t.valueType)] for k, x in sorted(v.items())]
    if isinstance(t, VariantType):
        return json.loads(v.toJson())
    return str(v)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("output", type=Path)
    parser.add_argument("--nested", action="store_true")
    args = parser.parse_args()
    fixture = nested_family if args.nested else family
    session = (SparkSession.builder.master("local[1]").appName("generator-fields")
               .config("spark.ui.enabled", "false").config("spark.sql.session.timeZone", "UTC")
               .config("spark.driver.host", "127.0.0.1").config("spark.driver.bindAddress", "127.0.0.1")
               .config("spark.pyspark.python", sys.executable).getOrCreate())
    try:
        assert session.version == "4.2.0"
        bench = session.createDataFrame(fixture.ROWS, StructType.fromJson(fixture.SCHEMA))
        bench.createOrReplaceTempView("bench")
        results = []
        for ansi in (False, True):
            session.conf.set("spark.sql.ansi.enabled", str(ansi).lower())
            for name, sql in fixture.queries().items():
                r = dict(id=name, sql=sql, ansi=ansi)
                try:
                    df = session.sql(sql)
                    data = df.collect()
                    r["schema"] = json.loads(df._jdf.queryExecution().executedPlan().schema().json())
                    r["rows"] = sorted((encode(v, df.schema) for v in data), key=lambda v: json.dumps(v, separators=(",",":")))
                except PySparkException as exc:
                    r["error"] = exc.getCondition() or type(exc).__name__
                results.append(r)
        raw = json.dumps(dict(spark_version=session.version, input_schema=fixture.SCHEMA, cases=results), sort_keys=True, separators=(",",":")) + "\n"
        args.output.write_bytes(gzip.compress(raw.encode(), mtime=0))
    finally:
        session.stop()


if __name__ == "__main__":
    main()
