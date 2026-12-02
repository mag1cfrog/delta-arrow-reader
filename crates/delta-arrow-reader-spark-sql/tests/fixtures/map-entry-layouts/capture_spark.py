"""Capture the map entry statement forms on Spark 4.2.0."""

import json
from pathlib import Path
import sys

from pyspark.sql import SparkSession
from pyspark.sql.types import ArrayType, MapType, StructType

CASES = {
    "map_entries": "SELECT id, map_entries(m) AS v FROM bench ORDER BY id",
    "map_from_entries": "SELECT id, map_from_entries(map_entries(m)) AS v FROM bench ORDER BY id",
    "explode": "SELECT id, explode(m) AS (k,v) FROM bench ORDER BY id,k",
    "explode_outer": "SELECT id, explode_outer(m) AS (k,v) FROM bench ORDER BY id,k",
    "posexplode": "SELECT id, posexplode(m) AS (pos,k,v) FROM bench ORDER BY id,pos",
    "posexplode_outer": "SELECT id, posexplode_outer(m) AS (pos,k,v) FROM bench ORDER BY id,pos",
    "inline": "SELECT id, inline(map_entries(m)) FROM bench ORDER BY id,key",
    "inline_outer": "SELECT id, inline_outer(map_entries(m)) FROM bench ORDER BY id,key",
    "transform": "SELECT id, transform(map_entries(m), e -> e.key) AS v FROM bench ORDER BY id",
    "filter": "SELECT id, filter(map_entries(m), e -> e.value IS NULL) AS v FROM bench ORDER BY id",
    "entry_key": "SELECT id, get(map_entries(m),0).key AS v FROM bench ORDER BY id",
    "entry_value": "SELECT id, get(map_entries(m),0).value AS v FROM bench ORDER BY id",
    "cast": "SELECT id, CAST(m AS STRING) AS v FROM bench ORDER BY id",
}


def encode(value, dtype):
    if value is None:
        return None
    if isinstance(dtype, StructType):
        return [encode(v, f.dataType) for v, f in zip(value, dtype.fields, strict=True)]
    if isinstance(dtype, ArrayType):
        return [encode(v, dtype.elementType) for v in value]
    if isinstance(dtype, MapType):
        return [[encode(k, dtype.keyType), encode(v, dtype.valueType)] for k, v in sorted(value.items())]
    return str(value)


def main():
    spark = (SparkSession.builder.master("local[1]").appName("map-entry-layouts")
             .config("spark.ui.enabled", "false").config("spark.driver.host", "127.0.0.1")
             .config("spark.driver.bindAddress", "127.0.0.1").getOrCreate())
    try:
        assert spark.version == "4.2.0"
        inputs = json.loads((Path(__file__).parent.parent / "map-entries-native/spark-reference.json").read_text())["inputs"]
        rows = []
        for id_, entries in inputs:
            m = "NULL" if entries is None else "map(" + ",".join(
                f"'{k}',{v if v is not None else 'NULL'}" for k, v in entries) + ")"
            rows.append(f"(CAST({id_} AS BIGINT),CAST({m} AS MAP<STRING,BIGINT>))")
        spark.sql("CREATE OR REPLACE TEMP VIEW bench AS VALUES " + ",".join(rows) + " AS t(id,m)")
        capture = {"spark_version": spark.version, "inputs": inputs, "cases": []}
        for name, sql in CASES.items():
            modes = []
            for ansi in (False, True):
                spark.conf.set("spark.sql.ansi.enabled", str(ansi).lower())
                frame = spark.sql(sql)
                schema = json.loads(frame._jdf.queryExecution().executedPlan().schema().json())
                modes.append({"ansi": ansi, "schema": schema,
                              "rows": [encode(row, frame.schema) for row in frame.collect()]})
            capture["cases"].append({"name": name, "sql": sql, "modes": modes})
        Path(sys.argv[1]).write_text(json.dumps(capture, indent=2) + "\n")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
