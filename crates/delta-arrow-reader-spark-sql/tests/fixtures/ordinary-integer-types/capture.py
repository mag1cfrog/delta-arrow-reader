"""Run one committed manifest against Spark 4.2.0 in both ANSI modes."""
from pathlib import Path
import gzip
import json
import sys

from pyspark.sql import SparkSession

def capture(directory):
    statements = json.loads((directory / "queries.json").read_text())
    spark = (SparkSession.builder.master("local[1]").appName("ordinary-sql-types")
             .config("spark.ui.enabled", "false").getOrCreate())
    try:
        assert spark.version == "4.2.0"
        records = []
        for ansi in [False, True]:
            spark.conf.set("spark.sql.ansi.enabled", str(ansi).lower())
            for sql in statements:
                frame = spark.sql(sql)
                rows = [row[0] for row in frame.collect()]
                records.append(dict(ansi=ansi, sql=sql, type=frame.schema[0].dataType.simpleString(),
                                    rows=[v.isoformat() if hasattr(v, "isoformat") else v for v in rows]))
        data = (json.dumps(records, sort_keys=True, separators=(",", ":")) + "\n").encode()
        (directory / "spark.json.gz").write_bytes(gzip.compress(data,mtime=0))
    finally:
        spark.stop()

if __name__ == "__main__":
    capture(Path(__file__).resolve().parent / sys.argv[1])
