"""Capture binary string operations and their executed types with Spark 4.2.0."""
import gzip
import json
from pathlib import Path
from pyspark.sql import SparkSession

def expressions():
    for name in ["len","length","char_length","character_length","octet_length","bit_length","base64","hex","reverse"]:
        yield name, f"{name}(v)"
    for name in ["contains","startswith","endswith","concat"]:
        yield name, f"{name}(v, X'42')"
    for name in ["lpad","rpad"]:
        for suffix in ["", ", X'01FF'"]:
            yield name, f"{name}(v, 6{suffix})"
    for name in ["substr","substring"]:
        yield name, f"{name}(v, 2, 2)"
    for name in ["left","right"]:
        for n in ["-1","0","1","3","20","CAST(NULL AS INT)","i"] + (["2147483647", "CAST(-2147483648 AS INT)"] if name == "left" else []):
            yield name, f"{name}(v, {n})"
    for n in ["overlay(v PLACING X'00FF' FROM 2)",
              "overlay(v PLACING X'FF' FROM 2 FOR 1)",
              "overlay(v PLACING X'FF' FROM 1 FOR 0)",
              "overlay(v PLACING X'' FROM 1 FOR 2)",
              "overlay(v, X'CC', i, 2)",
              "overlay(v, X'CC', 0, 1)",
              "overlay(v, X'CC', -1, 1)",
              "overlay(v, X'CC', 12, 2)",
              "overlay(v, X'CC', -3, 1)",
              "overlay(v, X'CC', 3, -7)",
              "overlay(v, X'CC', 3, i - 3)",
              "overlay(v, X'CC', CAST(NULL AS INT), 1)",
              "overlay(v, X'CC', 2147483647, 1)",
              "overlay(v, X'CC', CAST(-2147483648 AS INT), 2)",
              "overlay(v, X'CC', 2, CAST(NULL AS INT))",
              "overlay(v, CAST(NULL AS BINARY), 2, 1)"]:
        yield "overlay", n
    for name in ["to_char","to_varchar"]:
        yield name, f"{name}(v, 'hex')"
    for name in ["format_string","printf"]:
        yield name, f"{name}('%b', v)"
    yield "elt", "elt(i, v, X'01', X'02')"
    yield "decode","decode(v, 'ISO-8859-1')"
    yield "try_to_binary","try_to_binary(v, 'utf-8')"

def documented():
    yield 'left', "SELECT left(encode('Spark SQL', 'utf-8'), 3)"
    yield 'overlay', "SELECT overlay(encode('Spark SQL', 'utf-8') PLACING encode('_', 'utf-8') FROM 6)"
    yield 'overlay', "SELECT overlay(encode('Spark SQL', 'utf-8') PLACING encode('CORE', 'utf-8') FROM 7)"
    yield 'overlay', "SELECT overlay(encode('Spark SQL', 'utf-8') PLACING encode('ANSI ', 'utf-8') FROM 7 FOR 0)"
    yield 'overlay', "SELECT overlay(encode('Spark SQL', 'utf-8') PLACING encode('tructured', 'utf-8') FROM 2 FOR 4)"

def main():
    spark=(SparkSession.builder.master("local[1]").appName("binary-string-results")
           .config("spark.ui.enabled","false").getOrCreate())
    try:
        assert spark.version=="4.2.0"
        rows=[]
        for ansi in [False,True]:
            spark.conf.set("spark.sql.ansi.enabled",str(ansi).lower())
            statements = []
            for name,expr in expressions():
                sql=(f"SELECT {expr} AS result FROM VALUES (1, X'41424344'), (2, X'FF0042'), "
                     "(3, X''), (4, CAST(NULL AS BINARY)) AS t(i,v) ORDER BY i")
                statements.append((name, sql))
            for name, sql in documented():
                statements.append((name, sql))
            for name, sql in statements:
                row=dict(ansi=ansi,function=name,sql=sql)
                try:
                    frame=spark.sql(sql)
                    row["type"]=frame.schema[0].dataType.simpleString()
                    row["rows"]=[bytes(v[0]).hex() if isinstance(v[0],(bytes,bytearray)) else v[0] for v in frame.collect()]
                except Exception as e:
                    condition=getattr(e,"getCondition",lambda:None)()
                    if not condition:raise
                    row["error"]=condition
                rows.append(row)
        data=(json.dumps(rows,sort_keys=True,ensure_ascii=True,separators=(",",":"))+"\n").encode()
        Path(__file__).with_name("spark.json.gz").write_bytes(gzip.compress(data,mtime=0))
    finally:
        spark.stop()

if __name__=="__main__":
    main()
