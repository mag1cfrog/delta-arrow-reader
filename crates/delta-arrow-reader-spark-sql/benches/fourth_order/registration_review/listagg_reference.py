"""Capture Spark's reference for the existing successful listagg_string_path test."""

import json
from pathlib import Path

from pyspark.sql import SparkSession, functions as F


def main():
    spark = (
        SparkSession.builder.master("local[1]")
        .appName("listagg-existing-reference")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    try:
        assert spark.version == "4.2.0"
        fixture = spark.range(8192, numPartitions=1).select(
            F.when(F.col("id") == 0, F.lit("kept")).alias("s")
        )
        fixture.createOrReplaceTempView("long_input")
        stats = fixture.agg(F.count("*"), F.count("s")).first()
        assert tuple(stats) == (8192, 1)
        modes = []
        for ansi in (False, True):
            spark.conf.set("spark.sql.ansi.enabled", str(ansi).lower())
            result = spark.sql(
                "SELECT listagg(s, :delimiter) AS value FROM long_input",
                args={"delimiter": "x" * 262144},
            )
            rows = [r.value for r in result.collect()]
            types = [f.dataType.simpleString() for f in result.schema]
            assert rows == ["kept"] and types == ["string"]
            modes.append(dict(ansi=ansi, rows=rows, executed_types=types))
        out = dict(
            spark=spark.version,
            input_rows=8192,
            nonnull_rows=1,
            delimiter_bytes=262144,
            modes=modes,
        )
        Path(__file__).with_name("listagg-spark.json").write_text(
            json.dumps(out, indent=2) + "\n"
        )
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
