"""Capture Spark 4.2.0 interval fields and aliases for all ANSI interval qualifiers."""
import gzip
import json
from decimal import Decimal
from pathlib import Path
from pyspark.sql import SparkSession

FIELDS = "D DAY DAYS H HOUR HOURS HR HRS M MIN MINS MINUTE MINUTES MON MONS MONTH MONTHS S SEC SECOND SECONDS SECS Y YEAR YEARS YR YRS".split()

def sources():
    for units, literal in [
        (["YEAR", "MONTH"], "INTERVAL '2021-11' YEAR TO MONTH"),
        (["DAY", "HOUR", "MINUTE", "SECOND"], "INTERVAL '123 23:55:59.002001' DAY TO SECOND"),
    ]:
        for start, unit in enumerate(units):
            for end in units[start:]:
                name = unit if unit == end else unit + " TO " + end
                yield name, f"CAST({literal} AS INTERVAL {name})"
    yield "calendar", "make_interval(2, 11, 0, 23, 19, 55, 59.002001)"

def main():
    spark = (SparkSession.builder.master("local[1]").appName("interval-field-matrix")
             .config("spark.ui.enabled", "false").getOrCreate())
    try:
        assert spark.version == "4.2.0"
        records = []
        for ansi in [False, True]:
            spark.conf.set("spark.sql.ansi.enabled", str(ansi).lower())
            for name, literal in sources():
                values = f"(1, {literal}), (2, -({literal})), (3, NULL)"
                if name == "calendar":
                    carry = "make_interval(0, 0, 0, 1, 49, 92, 2.125)"
                    values += f", (4, {carry}), (5, -({carry}))"
                source = f" FROM VALUES {values} AS t(i, v) ORDER BY i"
                for fn in ["extract", "date_part", "datepart"]:
                    accepted = {}
                    for field in FIELDS:
                        expr = f"extract({field} FROM v)" if fn == "extract" else f"{fn}('{field}', v)"
                        sql = "SELECT " + expr + " AS result" + source
                        row = dict(ansi=ansi, qualifier=name, function=fn, field=field, sql=sql)
                        try:
                            row["type"] = spark.sql(sql).schema[0].dataType.simpleString()
                        except Exception as exc:
                            condition = getattr(exc, "getCondition", lambda: None)()
                            if not condition:
                                raise
                            row["error"] = condition
                        else:
                            accepted[field] = (expr, row)
                        records.append(row)
                    if accepted:
                        cols = ", ".join(f"{expr} AS c{i}" for i, (expr, _) in enumerate(accepted.values()))
                        rows = spark.sql("SELECT " + cols + source).collect()
                        for j, (_, record) in enumerate(accepted.values()):
                            record["rows"] = [str(r[j]) if isinstance(r[j], Decimal) else r[j] for r in rows]
        data = (json.dumps(records, sort_keys=True, separators=(",", ":")) + "\n").encode()
        Path(__file__).with_name("spark.json.gz").write_bytes(gzip.compress(data, mtime=0))
    finally:
        spark.stop()

if __name__ == "__main__":
    main()
