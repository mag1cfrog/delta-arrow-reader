"""Capture Spark map and map_from_arrays for scalar and column list arguments."""
from itertools import product
import json
from pathlib import Path
import sys

from pyspark.sql import SparkSession
from pyspark.sql.types import ArrayType


def argument(side, form, width, null_side):
    kind = "STRING" if side == "left" else "BIGINT"
    items = ["'a'", "'b'"] if side == "left" else ["2L", "3L"]
    alternate = "'other'" if side == "left" else "11L"
    value = "array(" + ",".join(items[:width]) + ")"
    if null_side in (side, "both"):
        value = f"CAST(NULL AS ARRAY<{kind}>)"
    if form == "scalar":
        return value
    return f"CASE WHEN id >= 0 THEN {value} ELSE array({alternate}) END"


def encode(value, dtype):
    if value is None:
        return None
    if isinstance(dtype, ArrayType):
        return [encode(v, dtype.elementType) for v in value]
    return str(value)


def main():
    spark = (SparkSession.builder.master("local[1]").appName("map-list-arguments")
             .config("spark.ui.enabled", "false").config("spark.driver.bindAddress", "127.0.0.1")
             .config("spark.driver.host", "127.0.0.1").getOrCreate())
    try:
        assert spark.version == "4.2.0"
        spark.range(4).createOrReplaceTempView("bench")
        cases = []
        for name, width, nulls, left, right in product(
                ("map", "map_from_arrays"), (1, 2), ("none", "left", "right", "both"),
                ("scalar", "column"), ("scalar", "column")):
            x = argument("left", left, width, nulls)
            y = argument("right", right, width, nulls)
            sql = f"SELECT id, {name}({x}, {y}) AS value FROM bench ORDER BY id"
            modes = []
            for ansi in (False, True):
                spark.conf.set("spark.sql.ansi.enabled", str(ansi).lower())
                try:
                    frame = spark.sql(sql)
                    schema = json.loads(frame._jdf.queryExecution().executedPlan().schema().json())
                    # A Spark map can have array keys; use parallel key/value
                    # arrays to preserve its entries when crossing into Python.
                    pairs = frame.selectExpr("id", "map_keys(value) AS keys", "map_values(value) AS vals")
                    dtype = frame.schema["value"].dataType
                    rows = [[str(row.id), None if row.keys is None else [
                        [encode(k, dtype.keyType), encode(v, dtype.valueType)]
                        for k, v in zip(row.keys, row.vals, strict=True)]] for row in pairs.collect()]
                    result = {"schema": schema, "rows": rows}
                except Exception as err:
                    condition = getattr(err, "getCondition", lambda: None)()
                    if not condition:
                        raise
                    result = {"error": condition}
                modes.append({"ansi": ansi, **result})
            cases.append({"function": name, "width": width, "null": nulls, "left": left,
                          "right": right, "sql": sql, "modes": modes})
        Path(sys.argv[1]).write_text(json.dumps({"spark_version": spark.version, "cases": cases},
                                               separators=(",", ":")) + "\n")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
