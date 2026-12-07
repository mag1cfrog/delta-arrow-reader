"""Capture the three-argument extrema in Spark 4.2.0, in both ANSI modes."""
import json
from pathlib import Path

from pyspark.sql import SparkSession


def statements():
    data = "FROM VALUES (1, 'a', 10), (2, 'b', 50), (3, 'c', 20) AS t(i,v,k)"
    mixed = "FROM VALUES (1, 7, 2), (2, NULL, 6), (3, 3, NULL), (4, 5, 4) AS t(i,v,k)"
    ties = "FROM VALUES (1, 'a', 1), (2, 'b', 1), (3, 'c', 1), (4, 'd', 2) AS t(i,v,k)"
    for name, val, count, source, window in [
        ("two", "v", "2", data, ""),
        ("partition", "v", "2", data, " OVER ()"),
        ("one", "v", "1", data, ""),
        ("more_than_rows", "v", "8", data, ""),
        ("folded", "v", "1 + 1", data, ""),
        ("nulls", "v", "3", mixed, ""),
        ("all_null_order", "v", "2", mixed + " WHERE k IS NULL", ""),
        ("empty", "v", "2", mixed + " WHERE false", ""),
        ("ties", "v", "3", ties, ""),
        ("nested", "array(v, v)", "2", mixed, ""),
        ("sliding", "v", "2", mixed,
         " OVER (ORDER BY i ROWS BETWEEN 1 PRECEDING AND CURRENT ROW)"),
        ("empty_frame", "v", "2", data,
         " OVER (ORDER BY i ROWS BETWEEN 3 PRECEDING AND 1 PRECEDING)"),
        ("largest_count", "v", "100000", data, ""),
        ("over_limit", "v", "100001", data, ""),
        ("bool_count", "v", "true", data, ""),
        ("bad_string_count", "v", "'abc'", data, ""),
        ("array_order", "v", "2", "FROM VALUES ('a', array(1, 3)), ('b', array(1, 4)) AS t(v,k)", ""),
        ("struct_order", "v", "2", "FROM VALUES ('a', struct(1, 4)), ('b', struct(1, 2)) AS t(v,k)", ""),
        ("map_order", "v", "2", "FROM VALUES ('a', map(1, 2)) AS t(v,k)", ""),
        ("float_order", "v", "3", "FROM VALUES ('a', CAST('NaN' AS DOUBLE)), ('b', 0D), ('c', 2D) AS t(v,k)", ""),
        ("zero", "v", "0", data, ""),
        ("negative", "v", "-1", data, ""),
        ("null_count", "v", "CAST(NULL AS INT)", data, ""),
        ("column_count", "v", "i", data, ""),
        ("bigint_count", "v", "2L", data, ""),
        ("smallint_count", "v", "2S", data, ""),
        ("decimal_count", "v", "2.5", data, ""),
        ("string_count", "v", "'2'", data, ""),
    ]:
        for function in ("max_by", "min_by"):
            order = " ORDER BY i" if window else ""
            yield name, function, f"SELECT {function}({val}, k, {count}){window} AS result {source}{order}"

    duplicate = "FROM VALUES (1, 9), (1, 9), (2, 5), (3, 6) AS t(v,k)"
    for function in ("max_by", "min_by"):
        for case, query in [
            ("distinct", f"SELECT {function}(DISTINCT v, k, 2) AS result {duplicate}"),
            ("filtered", f"SELECT {function}(v, k, 2) FILTER (WHERE k < 9) AS result {duplicate}"),
            ("grouped", f"SELECT {function}(v, k, 2) AS result {duplicate} GROUP BY k ORDER BY k"),
            ("partition_by", f"SELECT {function}(v, k, 2) OVER (PARTITION BY k) AS result {duplicate} ORDER BY k,v"),
            ("two_counts", f"SELECT array({function}(v,k,1), {function}(v,k,2)) AS result {duplicate}"),
            ("null_value_type", f"SELECT {function}(NULL, k, 2) AS result {duplicate}"),
            ("negative_zero", f"SELECT {function}(v, k, 1) AS result FROM VALUES ('a', -0.0D), ('b', 0D) AS t(v,k)"),
        ]:
            yield case, function, query


def main():
    spark = (SparkSession.builder.master("local[1]").appName("top-by-count")
             .config("spark.ui.enabled", "false")
             .config("spark.sql.shuffle.partitions", "1").getOrCreate())
    try:
        assert spark.version == "4.2.0"
        records = []
        for ansi in (False, True):
            spark.conf.set("spark.sql.ansi.enabled", str(ansi).lower())
            for case, function, sql in statements():
                row = dict(case=case, function=function, ansi=ansi, sql=sql)
                try:
                    df = spark.sql(sql)
                    row["type"] = df.schema[0].dataType.simpleString()
                    row["rows"] = [r.result for r in df.collect()]
                except Exception as error:
                    condition = getattr(error, "getCondition", lambda: None)()
                    if not condition:
                        raise
                    row["error"] = condition
                records.append(row)
        Path(__file__).with_name("spark.json").write_text(
            json.dumps({"spark": spark.version, "cases": records}, indent=2) + "\n"
        )
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
