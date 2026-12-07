"""Capture compact scalar results for the literal conformance cases with Spark 4.2.0."""
import json
from pathlib import Path

from pyspark.sql import SparkSession


def cases():
    for function in ("length", "len", "char_length", "character_length", "octet_length", "bit_length", "crc32"):
        for kind in ("string", "binary"):
            yield function, kind, 1, f"{function}({{literal}})"
    yield "ascii", "string", 1, "ascii({literal})"
    for function in ("instr", "locate", "find_in_set", "startswith", "endswith", "contains"):
        for position in (1, 2):
            args = ["'a'", "'a'"]
            args[position - 1] = "{literal}"
            yield function, "string", position, f"{function}({', '.join(args)})"
    for function in ("startswith", "endswith", "contains"):
        for position in (1, 2):
            args = ["X'61'", "X'61'"]
            args[position - 1] = "{literal}"
            yield function, "binary", position, f"{function}({', '.join(args)})"


def main():
    size = 262144
    rows = 8192
    spark = (SparkSession.builder.master("local[1]").appName("literal-conformance")
             .config("spark.ui.enabled", "false").config("spark.driver.host", "127.0.0.1")
             .config("spark.driver.bindAddress", "127.0.0.1").getOrCreate())
    try:
        assert spark.version == "4.2.0"
        spark.range(rows, numPartitions=1).createOrReplaceTempView("bench")
        captured = []
        for function, kind, position, expr in cases():
            literal = "'" + "a" * size + "'" if kind == "string" else "X'" + "61" * size + "'"
            modes = []
            for ansi in (False, True):
                spark.conf.set("spark.sql.ansi.enabled", str(ansi).lower())
                query = spark.sql("SELECT id, " + expr.format(literal=literal) + " AS value FROM bench")
                result = sorted(query.collect(), key=lambda row: row.id)
                assert len(result) == rows
                assert all(row.id == i and row.value == result[0].value for i, row in enumerate(result))
                modes.append({"ansi": ansi, "types": [f.dataType.simpleString() for f in query.schema],
                              "value": result[0].value})
            captured.append({"name": function, "input": kind, "position": position,
                             "expression": expr, "modes": modes})
        out = {"spark_version": spark.version, "rows": rows, "literal_bytes": size, "cases": captured}
        Path(__file__).with_name("spark.json").write_text(json.dumps(out, indent=2) + "\n")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
