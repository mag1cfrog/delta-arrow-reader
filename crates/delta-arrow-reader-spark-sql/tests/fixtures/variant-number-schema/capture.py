"""Record the aggregate schemas of JSON numeric tokens in Spark 4.2.0."""
import gzip
import json
from pathlib import Path
from pyspark.sql import SparkSession

def matrices():
    for number in ["0","-9","1.23","1.2300","0.0001","-0.00","-1234.50","1e2","1.2e-3","12345678901234567890","123456789012345678901234567890123456789",
                   "0.12345678901234567890123456789012345678","0.123456789012345678901234567890123456789"]:
        yield ["{\"n\":"+number+"}"]
    yield ['{"a":1}','{"b":true}','{"c":1.23}']
    yield ['{"n":1.23}','{"n":1234.567}','{"n":null}']
    yield ['{"n":[0.001,2.0]}','{"n":[1,2]}']
    yield ['{"n":{"f":1.20}}','{"n":{"f":0.003}}']
    yield ['{"n":2.50}','{"n":1e1}']
    yield ['{}','null',None]
    for a,b in [
        ('99999999999999999999999999999999999999','0.00000000000000000000000000000000000001'),
        ('12345678901234567890123456789012345678','0.123456'),
        ('1.0','1'), ('1.0','1.5e0'), ('1','1e0'), ('-0.0','0.000'), ('1.23','"1.23"'),
        ('1.20','false'), ('1.000000000000000000000000000000000000000000','1.0')
    ]:
        yield ['{"x":'+a+'}', '{"x":'+b+'}']
    for v in ('9223372036854775807','9223372036854775808','-9223372036854775809',
              '18446744073709551615','18446744073709551616','-0','0.0',
              '0.000000000000000000000000000000000000001',
              '1234567890123456789012345678901234567890.0',
              '1.000000000000000000000000000000000000000000','9.900E1'):
        yield ['{"x":'+v+'}']
    yield ['{"3.14":"123.45","z":[0.125, "0.6"]}', '{"z":[null,1.000]}']


def main():
    spark=(SparkSession.builder.master("local[1]").appName("variant-number-schemas")
           .config("spark.ui.enabled","false").getOrCreate())
    try:
        assert spark.version=="4.2.0"
        cases=[]
        for ansi in (False,True):
            spark.conf.set("spark.sql.ansi.enabled",str(ansi).lower())
            for inputs in matrices():
                values=", ".join(f"({i}, "+("CAST(NULL AS STRING)" if v is None else "'"+v+"'")+")" for i,v in enumerate(inputs))
                for over in (""," OVER ()"):
                    sql=f"SELECT schema_of_variant_agg(parse_json(v)){over} AS result FROM VALUES {values} AS t(i,v)"
                    df=spark.sql(sql)
                    cases.append(dict(ansi=ansi,sql=sql,type=df.schema[0].dataType.simpleString(),rows=[r.result for r in df.collect()]))
        data=(json.dumps(cases,sort_keys=True,separators=(",",":"))+"\n").encode()
        Path(__file__).with_name("spark.json.gz").write_bytes(gzip.compress(data,mtime=0))
    finally:
        spark.stop()

if __name__=="__main__":
    main()
