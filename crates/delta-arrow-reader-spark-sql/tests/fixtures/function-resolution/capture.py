"""Record the executed Spark 4.2.0 schema and ordered rows for each SQL input."""
import json
import struct
from pathlib import Path

from pyspark.errors import AnalysisException
from pyspark.sql import SparkSession


def encode(value):
    if value is None:
        return None
    if isinstance(value, float):
        return struct.pack(">d", value).hex()
    return str(value)


def main():
    root = Path(__file__).resolve().parent
    spark = (SparkSession.builder.master("local[1]")
             .config("spark.ui.enabled", "false")
             .config("spark.sql.shuffle.partitions", "1")
             .config("spark.sql.session.timeZone", "UTC").getOrCreate())
    try:
        assert spark.version == "4.2.0"
        for path in sorted(root.glob("*.sql.json")):
            queries = json.loads(path.read_text())
            cases = []
            for ansi in (False, True):
                spark.conf.set("spark.sql.ansi.enabled", str(ansi).lower())
                for name, sql in queries.items():
                    try:
                        frame = spark.sql(sql)
                    except AnalysisException as error:
                        cases.append(dict(id=name, ansi=ansi, condition=error.getCondition()))
                        continue
                    rows = [[encode(v) for v in row] for row in frame.collect()]
                    plan = frame._jdf.queryExecution().executedPlan()
                    cases.append(dict(id=name, ansi=ansi, ordered=True, rows=rows,
                                      schema=json.loads(plan.schema().json())))
            output = dict(spark_version=spark.version, timezone="UTC", cases=cases)
            path.with_suffix("").with_suffix(".spark.json").write_text(
                json.dumps(output, indent=2) + "\n")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
