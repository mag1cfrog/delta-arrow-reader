"""Compare untyped NULL expressions and typed neighbors for each affected function."""
import gzip,json
from pathlib import Path
from pyspark.sql import SparkSession
def cases():
    funcs={"array_distinct":"array_distinct(v)","positive":"positive(v)","reverse":"reverse(v)",
           "shuffle":"shuffle(v)","slice":"slice(v,1,2)","make_date":"make_date(v,7,1)"}
    for name,expr in funcs.items():
        for value in ["NULL","CAST(NULL AS VOID)","CASE WHEN true THEN NULL ELSE NULL END"]:
            yield name, "SELECT "+expr.replace("(v","("+value,1)+" AS result"
        yield name, f"SELECT {expr} AS result FROM VALUES (1, NULL),(2,NULL) AS t(i,v) ORDER BY i"
        if name in ("array_distinct","shuffle","slice","reverse"):
            for typ in ("ARRAY<VOID>","ARRAY<INT>"):
                yield name, f"SELECT {expr} AS result FROM VALUES (0, CAST(NULL AS {typ})) AS t(i,v)"
            for single in ("array(1)","array(CAST(NULL AS INT))","array()"):
                yield name, f"SELECT {expr} AS result FROM VALUES ({single}) AS t(v)"
        if name in ("positive","make_date"):
            for value in ["CAST(NULL AS INT)","CAST(2020 AS INT)"]:
                yield name, f"SELECT {expr} AS result FROM VALUES ({value}) AS t(v)"
    for args in ["2019,NULL,1","2019,7,NULL","NULL,NULL,NULL"]:
        yield "make_date",f"SELECT make_date({args}) AS result"
    for length in ["NULL","-1","0","1"]:
        yield "slice",f"SELECT slice(NULL,1,{length}) AS result"
    yield "reverse","SELECT reverse(CAST(NULL AS STRING)) AS result"
    yield "reverse","SELECT reverse('café') AS result"
    yield "positive","SELECT positive(CAST(NULL AS DOUBLE)) AS result"

def main():
    root=Path(__file__).resolve().parent
    spark=SparkSession.builder.master("local[1]").appName("typed-null-results").config("spark.ui.enabled","false").getOrCreate()
    try:
        assert spark.version=="4.2.0"
        rows=[]
        for ansi in [False,True]:
            spark.conf.set("spark.sql.ansi.enabled",str(ansi).lower())
            for name,sql in dict.fromkeys(cases()):
                df=spark.sql(sql)
                values=[x[0] for x in df.collect()]
                rows.append(dict(function=name,sql=sql,ansi=ansi,type=df.schema[0].dataType.simpleString(),
                                 rows=[x.isoformat() if hasattr(x,"isoformat") else x for x in values]))
        (root/"targeted.json.gz").write_bytes(gzip.compress((json.dumps(rows,sort_keys=True,separators=(",",":"))+"\n").encode(),mtime=0))
    finally:spark.stop()
if __name__=="__main__":
    main()
