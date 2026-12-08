"""Capture Spark 4.2.0 results on the frozen million-row function fixture."""

import argparse
import json
import re
from pathlib import Path
from threading import Timer

from pyspark.sql import SparkSession

HERE = Path(__file__).resolve().parent

def main():
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("work", type=Path)
    args = cli.parse_args()
    work = args.work.resolve()
    input_parquet = work / "input.parquet"
    if not input_parquet.is_file():
        raise SystemExit("Run the Arrow fixture export and Parquet conversion first")
    cases = json.loads((HERE / "statements.json").read_bytes())["functions"]
    spark = (SparkSession.builder.master("local[2]").appName("ordinary-cost-references")
             .config("spark.ui.enabled", "false").config("spark.sql.session.timeZone", "UTC")
             .config("spark.sql.shuffle.partitions", "4").getOrCreate())
    assert spark.version == "4.2.0"
    results = work / "spark"
    results.mkdir(exist_ok=True)
    try:
        from pyspark.sql import DataFrame
        physical = spark.read.parquet(str(input_parquet))
        schema = spark._jsparkSession.parseDataType((work / "spark-schema.json").read_text())
        table = DataFrame(spark._jsparkSession.createDataFrame(physical._jdf.toJavaRDD(), schema), spark)
        assert table.schema.jsonValue() == json.loads((work / "spark-schema.json").read_bytes())
        table.createOrReplaceTempView("bench")
        assert spark.table("bench").count() == 1_000_000
        for ansi in (False, True):
            spark.conf.set("spark.sql.ansi.enabled", str(ansi).lower())
            for case in cases:
                label = f"{case['id']}-{'on' if ansi else 'off'}"
                receipt = results / (label + ".json")
                if receipt.exists():
                    recorded = json.loads(receipt.read_bytes())
                    if recorded["status"] == "ok" or "condition" in recorded:
                        continue
                spark.sparkContext.setJobGroup(label, label, interruptOnCancel=True)
                limit = Timer(300, spark.sparkContext.cancelJobGroup, args=(label,))
                limit.start()
                row = dict(id=case["id"], ansi=ansi)
                try:
                    frame = spark.sql(case["spark_sql"])
                    row["spark_types"] = [f.dataType.simpleString() for f in frame.schema]
                    row["schema"] = json.loads(frame._jdf.queryExecution().executedPlan().schema().json())
                    destination = results / label
                    frame.write.mode("overwrite").parquet(str(destination))
                    row["status"] = "ok"
                except Exception as error:
                    row["status"] = "failed"
                    row["error_class"] = type(error).__name__
                    condition = getattr(error, "getCondition", lambda: None)()
                    if condition and re.fullmatch(r"[A-Z0-9_.]+", condition):
                        row["condition"] = condition
                finally:
                    limit.cancel()
                    limit.join()
                receipt.write_text(json.dumps(row, sort_keys=True) + "\n")
    finally:
        spark.stop()

if __name__ == "__main__":
    main()
