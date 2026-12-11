"""Capture Spark's executed SUM schema and rows in UTC for the offline Rust test."""
import json
import struct
from pathlib import Path

from pyspark.sql import SparkSession


def encode(value):
    if value is None:
        return None
    if isinstance(value, float):
        return struct.pack(">d", value).hex()
    return str(value)


def main():
    cases = [
        ("literal", "SELECT sum(NULL) AS total"),
        ("column", "SELECT sum(v) AS total FROM VALUES (NULL), (NULL) AS t(v)"),
        ("empty", "SELECT sum(v) AS total FROM VALUES (NULL) AS t(v) WHERE false"),
        ("distinct", "SELECT sum(DISTINCT v) AS total FROM VALUES (NULL), (NULL) AS t(v)"),
        ("filtered", "SELECT sum(v) FILTER (WHERE keep) AS total FROM VALUES (NULL, true), (NULL, false) AS t(v, keep)"),
        ("grouped", "SELECT g, sum(v) AS total FROM VALUES (1,NULL), (1,NULL), (2,NULL) AS t(g,v) GROUP BY g ORDER BY g"),
        ("window", "SELECT sum(v) OVER () AS total FROM VALUES (NULL), (NULL) AS t(v)"),
        ("frame", "SELECT id, sum(v) OVER (PARTITION BY g ORDER BY id ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) AS total FROM VALUES (1,1,NULL), (2,1,NULL), (3,2,NULL) AS t(id,g,v) ORDER BY id"),
        ("typed_integer", "SELECT sum(CAST(NULL AS INT)) AS total"),
        ("typed_decimal", "SELECT sum(CAST(NULL AS DECIMAL(8,2))) AS total"),
        ("typed_double", "SELECT sum(CAST(NULL AS DOUBLE)) AS total"),
        ("mixed", "SELECT sum(v) AS a, sum(CAST(v AS DOUBLE)) AS b, sum(CAST(v AS STRING)) AS c FROM VALUES (1), (NULL), (3) AS t(v)"),
        ("orders", "WITH orders AS (SELECT * FROM VALUES (1,10,8,NULL), (2,10,4,NULL), (3,20,6,NULL), (4,20,-1,NULL) AS t(id,store,amount,discount)), stores AS (SELECT * FROM VALUES (10,'north'), (20,'south') AS s(store,region)) SELECT region, sum(amount) AS gross, sum(discount) AS discounts, count(*) AS orders_count FROM orders JOIN stores USING (store) WHERE amount > 0 GROUP BY region ORDER BY region"),
    ]
    spark = (SparkSession.builder.master("local[1]")
             .config("spark.ui.enabled", "false")
             .config("spark.sql.shuffle.partitions", "1")
             .config("spark.sql.session.timeZone", "UTC").getOrCreate())
    try:
        assert spark.version == "4.2.0"
        rows = []
        for ansi in (False, True):
            spark.conf.set("spark.sql.ansi.enabled", str(ansi).lower())
            for name, sql in cases:
                frame = spark.sql(sql)
                result = [[encode(x) for x in row] for row in frame.collect()]
                rows.append(dict(id=name, ansi=ansi, sql=sql, ordered=True, rows=result,
                                 schema=frame.schema.jsonValue()))
        output = dict(spark_version=spark.version, timezone="UTC", cases=rows)
        Path(__file__).with_name("sum-null.json").write_text(json.dumps(output, indent=2) + "\n")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
