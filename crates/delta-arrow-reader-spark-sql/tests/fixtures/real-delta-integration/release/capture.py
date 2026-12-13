"""Run with PySpark 4.2.0 and a query JSON path to refresh the reference."""
import datetime
import json
import sys
from pathlib import Path

from pyspark.errors import PySparkException
from pyspark.sql import SparkSession


def cell(value):
    if value is None:
        return None
    if isinstance(value, bool):
        return str(value).lower()
    if isinstance(value, datetime.datetime):
        return value.isoformat(sep=" ")
    return str(value)


def capture(spark, sql):
    try:
        frame = spark.sql(sql)
        plan = frame._jdf.queryExecution()
        analyzed = json.loads(frame._jdf.schema().json())["fields"]
        if len(analyzed) == 1 and analyzed[0]["type"] == "interval":
            # Python Row conversion cannot represent a Spark calendar interval.
            from py4j.java_gateway import get_field

            rows = []
            for row in frame._jdf.collectAsList():
                value = row.get(0)
                rows.append([None if value is None else [
                    get_field(value, "months"),
                    get_field(value, "days"),
                    get_field(value, "microseconds") * 1000,
                ]])
            fields = json.loads(plan.executedPlan().schema().json())["fields"]
            assert fields[0]["type"] == "interval"
            return dict(schema=[dict(name=fields[0]["name"], type="interval")], rows=rows)
        rows = frame.collect()
        fields = json.loads(plan.executedPlan().schema().json())["fields"]
        return dict(
            schema=[dict(name=f["name"], type=f["type"]) for f in fields],
            rows=[[cell(v) for v in row] for row in rows],
        )
    except PySparkException as error:
        assert error.getCondition()
        return dict(condition=error.getCondition())


def main():
    spark = (SparkSession.builder.master("local[1]")
             .config("spark.ui.enabled", "false")
             .config("spark.sql.shuffle.partitions", "1")
             .config("spark.sql.session.timeZone", "UTC").getOrCreate())
    try:
        assert spark.version == "4.2.0"
        # Match the logical input rows of registered_queries() in spark-sql-conformance.
        customers = spark.sql("""
            SELECT * FROM VALUES
            (1,NULL,NULL),(2,'a',NULL),(3,'z',NULL),
            (4,NULL,'us-west'),(5,'a','us-west'),(6,'z','us-west'),
            (7,NULL,'us-east'),(8,'a','us-east'),(9,'z','us-east')
            AS t(id, customer_name, region)
        """)
        for name in ["customers", "testRegression", "EMP"]:
            customers.createOrReplaceTempView(name)
        spark.sql("""
            SELECT * FROM VALUES (1,'file-a-1'),(3,'file-b-3'),(4,'file-b-4')
            AS t(id, customer_name)
        """).createOrReplaceTempView("active")
        for path in map(Path, sys.argv[1:]):
            data = json.loads(path.read_text())
            for ansi in [False, True]:
                spark.conf.set("spark.sql.ansi.enabled", str(ansi).lower())
                for case in data["cases"]:
                    answer = capture(spark, case["sql"])
                    if not ansi:
                        case["expected"] = answer
                        case.pop("ansi_on", None)
                    elif case["expected"] != answer:
                        case["ansi_on"] = answer
            path.write_text(json.dumps(data, indent=2) + "\n")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
