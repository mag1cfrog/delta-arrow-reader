"""Capture the source and destination sign conventions of Spark SQL CONV."""
import gzip
import json
import re
from pathlib import Path
from pyspark.sql import SparkSession

def cases():
    for source in (2,8,10,16,36):
        for dest in (-2,-8,-10,-16,-36,10,16):
            yield f"SELECT conv(v, {source}, {dest}) AS result FROM VALUES (1,'10'), (2,'-10'), (3,'0'), (4,'-0'), (5,'a'), (6,'-a'), (7,CAST(NULL AS STRING)) AS t(i,v) ORDER BY i"
    for number in ("-10","10","'-A'","' -10 '","'+10'","'F0Z'","'FFFFFFFFFFFFFFFF'","CAST(NULL AS STRING)"):
        yield f"SELECT conv({number},16,-10) AS result"
    for number in ["", "-", "-0", "0", "10000000000000000", "-FFFFFFFFFFFFFFFF", "00000000000000000001"]:
        for dest in (-10, 10):
            yield f"SELECT conv('{number}',16,{dest}) AS result"
    for source in range(2, 37):
        yield f"SELECT conv(v,{source},-{38-source}) AS result FROM VALUES (1,'10'),(2,'-10'),(3,'1?') AS t(i,v) ORDER BY i"
    for number in ("7FFFFFFFFFFFFFFF", "8000000000000000", "-8000000000000000", "FFFFFFFFFFFFFFFE", "FFFFFFFFFFFFFFFF", "-FFFFFFFFFFFFFFFF", "10000000000000001", "-10000000000000001", " -A ", "+F", "-"):
        yield f"SELECT conv('{number}',16,-16) AS result"
    for source,dest in [(-16,-10),(1,-10),(16,-1),(16,-37),(16,0),(16,36)]:
        yield f"SELECT conv('-10',{source},{dest}) AS result"
    yield "SELECT conv(v,16,-10) AS result FROM VALUES (1,-10),(2,20),(3,CAST(NULL AS INT)) AS t(i,v) ORDER BY i"
    yield "SELECT conv(v,s,d) AS result FROM VALUES (1,'-10',16,-10),(2,'10',2,-16),(3,'20',10,16),(4,'0',16,CAST(NULL AS INT)) AS t(i,v,s,d) ORDER BY i"

def signed_destination(sql):
    match = re.search(r",\s*(-?\d+)\) AS result", sql)
    return match is not None and -36 <= int(match.group(1)) <= -2

def main():
    spark=(SparkSession.builder.master("local[1]").appName("signed-conv")
           .config("spark.ui.enabled","false").getOrCreate())
    try:
        assert spark.version=="4.2.0"
        rows=[]
        for ansi in [False,True]:
            spark.conf.set("spark.sql.ansi.enabled",str(ansi).lower())
            for sql in cases():
                r=dict(ansi=ansi,sql=sql)
                try:
                    frame=spark.sql(sql)
                    r["type"]=frame.schema[0].dataType.simpleString()
                    r["rows"]=[row.result for row in frame.collect()]
                except Exception as err:
                    condition=getattr(err,"getCondition",lambda:None)()
                    if not condition: raise
                    r["error"]=condition
                rows.append(r)
        for name, query_rows in [
            ("spark", [r for r in rows if signed_destination(r["sql"])]),
            ("fixed-base-controls", [r for r in rows if "conv(v,s,d)" not in r["sql"] and not signed_destination(r["sql"])]),
            ("column-bases-control", [r for r in rows if "conv(v,s,d)" in r["sql"]]),
        ]:
            data = (json.dumps(query_rows, sort_keys=True, separators=(",", ":")) + "\n").encode()
            Path(__file__).with_name(name + ".json.gz").write_bytes(gzip.compress(data, mtime=0))
    finally:
        spark.stop()

if __name__=="__main__":
    main()
