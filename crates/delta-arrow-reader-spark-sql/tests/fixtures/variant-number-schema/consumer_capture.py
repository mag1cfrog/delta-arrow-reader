"""Record the schema and extraction of numbers in Spark VARIANT values."""
import gzip
import json
from pathlib import Path
from pyspark.sql import SparkSession

def queries():
    # Exercise other consumers of the same parsed representation and preserve NULL and parse failures.
    inputs = ["1.23","1.2300","0.0001","-0","-0.00","1.20e3","-5",
              "12345678901234567890123456789012345678","1.000000000000000000000000000000000000000",
              '"1.23"','{"amount":"8.90","n":1.23}','[false,1.230,1e2]','null',
              '{"v":1,"v":2}','[1','{"n":1.23} trailing',None]
    def literal(text):
        return "CAST(NULL AS STRING)" if text is None else "'" + text + "'"
    values=", ".join(f"({i}, {literal(text)})" for i,text in enumerate(inputs))
    for fn in ["schema_of_variant(v)", "to_json(v)", "try_variant_get(v, '$', 'decimal(38,6)')"]:
        yield f"SELECT {fn} AS result FROM (SELECT i, try_parse_json(s) AS v FROM VALUES {values} AS t(i,s)) ORDER BY i"
    numbers = ["1.23","1.2300","0.0001","-0","-0.00","1.20e3","-5",
               "12345678901234567890123456789012345678","0.00000000000000000000000000000000000001",None]
    numeric_values=", ".join(f"({i}, {literal(text)})" for i,text in enumerate(numbers))
    for kind in ["boolean","tinyint","smallint","int","bigint","float","double","string","decimal(38,6)","date","timestamp","binary"]:
        yield f"SELECT try_variant_get(v, '$', '{kind}') AS result FROM (SELECT i, try_parse_json(s) AS v FROM VALUES {numeric_values} AS t(i,s)) ORDER BY i"
    for text, kind in [("1.235","decimal(4,2)"),("-1.235","decimal(4,2)"),
                       ("-127.99","tinyint"),("128.0","tinyint"),
                       ("9223372036854775807.0","bigint"),("9223372036854775808.0","bigint"),
                       ("0.00001","boolean"),("9.25","float"),("9.25","double")]:
        for name in ["variant_get", "try_variant_get"]:
            source=literal('{"values":['+text+']}')
            yield f"SELECT {name}(parse_json({source}), '$.values[0]', '{kind}') AS result"
    for text in ['{"n":1.23}' , '{"n":"2.5","array":[0.001,1.0]}', '{"v":1,"v":2}', '[1']:
        yield f"SELECT schema_of_variant(parse_json({literal(text)})) AS result"
if __name__=="__main__":
    spark=SparkSession.builder.master("local[1]").appName("variant-number-consumers").config("spark.ui.enabled","false").config("spark.sql.session.timeZone","UTC").getOrCreate()
    try:
        assert spark.version=="4.2.0"
        records=[]
        for ansi in [False,True]:
            spark.conf.set("spark.sql.ansi.enabled",str(ansi).lower())
            for sql in queries():
                r=dict(sql=sql,ansi=ansi)
                try:
                    df=spark.sql(sql);r["type"]=df.schema[0].dataType.simpleString()
                    r["rows"]=[None if row[0] is None else str(row[0]) for row in df.collect()]
                except Exception as exc:
                    condition=getattr(exc,"getCondition",lambda:None)()
                    cause=getattr(exc,"java_exception",None)
                    for _ in range(8):
                        if condition or cause is None: break
                        try: condition=cause.getCondition()
                        except Exception: pass
                        cause=cause.getCause()
                    if not condition: raise
                    r["error"]=condition
                records.append(r)
        data=(json.dumps(records,sort_keys=True,separators=(",",":"))+"\n").encode()
        Path(__file__).with_name("consumers.json.gz").write_bytes(gzip.compress(data,mtime=0))
    finally:
        spark.stop()
