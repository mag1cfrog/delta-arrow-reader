"""Reproduce Spark's executed field nullability without retaining SQL result values."""
import argparse
import gzip
import json
from pathlib import Path
import re

from pyspark.sql import SparkSession


def public_name(name, ordinal):
    # Spark can use a literal expression, including its arguments, as a column name.
    if name in ('id', 'pos', 'key', 'value', 'col', 'r', 'result', 'v', 'x', 'y', 'a', 'b', 'c', 'm', 'k', 'detail', 'start', 'end', 'name', 'data', 'item', 'count', 'min', 'max', 'sum', 'element', 'year', 'month', 'day', 'hour', 'minute', 'second'):
        return name
    return f"field_{ordinal}"


def fields(values):
    return [{"name": public_name(f["name"], i), "nullable": f["nullable"],
             "type": safe_type(f["type"])} for i, f in enumerate(values)]


def safe_type(t):
    if isinstance(t, str):
        return t
    if t["type"] == "struct":
        return {"type": "struct", "fields": fields(t["fields"])}
    if t["type"] == "array":
        return {"type": "array", "containsNull":t["containsNull"], "elementType":safe_type(t["elementType"])}
    if t["type"] == "map":
        return {"type": "map", "keyType":safe_type(t["keyType"]), "valueType":safe_type(t["valueType"]),
                "valueContainsNull":t["valueContainsNull"]}
    raise ValueError("Unrecognized Spark type structure")


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("queries",type=Path)
    ap.add_argument("output",type=Path)
    args = ap.parse_args()
    spark = (SparkSession.builder.master("local[1]").appName("ordinary-field-nullability")
             .config("spark.driver.host","127.0.0.1").config("spark.driver.bindAddress","127.0.0.1")
             .config("spark.ui.enabled","false").config("spark.sql.session.timeZone","UTC")
             .config("spark.sql.shuffle.partitions","1").getOrCreate())
    try:
        assert spark.version == "4.2.0"
        queries = json.loads(args.queries.read_bytes())
        assert len(queries)==1432 and len({q["id"] for q in queries})==len(queries)
        out=[]
        for ansi in (False,True):
            spark.conf.set("spark.sql.ansi.enabled",str(ansi).lower())
            for q in queries:
                def observe():
                    r=dict(id=q["id"],ansi=ansi)
                    try:
                        df=spark.sql(q["sql"])
                        plan=df._jdf.queryExecution().executedPlan()
                        n=len(plan.executeCollect())
                        r["rows"]=n
                        r["schema"]=safe_type(json.loads(plan.schema().json()))
                        r["status"]="ok"
                    except Exception as exc:
                        cond=getattr(exc,"getCondition",None)
                        name=(cond() if cond else None) or type(exc).__name__
                        r["status"]="error"
                        r["condition"]=name if re.fullmatch(r'[A-Za-z0-9_.]+',name) else "unclassified"
                    return r
                r=observe()
                if r.get("condition")=="UNSUPPORTED_TIME_TYPE":
                    spark.conf.set("spark.sql.timeType.enabled","true")
                    try:r["time_enabled"]=observe()
                    finally:spark.conf.set("spark.sql.timeType.enabled","false")
                out.append(r)
        assert len(out)==2864
        args.output.write_bytes(gzip.compress((json.dumps(out,sort_keys=True,separators=(",",":"))+"\n").encode(),mtime=0))
    finally:
        spark.stop()


if __name__=="__main__":
    main()
