from pathlib import Path
import gzip,json
from pyspark.sql import SparkSession
spark=SparkSession.builder.master("local[1]").appName("regexp-arity").config("spark.ui.enabled","false").getOrCreate()
try:
 assert spark.version=="4.2.0"
 rows=[]
 for ansi in [False,True]:
  spark.conf.set("spark.sql.ansi.enabled",str(ansi).lower())
  for name in ["regexp_count","regexp_instr"]:
   args=["'ab'","'b'", "1","1","0","''","0"]
   for n in range(1,8):
    sql=f"SELECT {name}({', '.join(args[:n])}) AS result";r=dict(ansi=ansi,sql=sql,name=name,arity=n)
    try:
     df=spark.sql(sql);r['type']=df.schema[0].dataType.simpleString();r['rows']=[x[0] for x in df.collect()]
    except Exception as e:
     cond=getattr(e,'getCondition',lambda:None)()
     if not cond:raise
     r['error']=cond
    rows.append(r)
 Path(__file__).with_name('regexp-arity.json.gz').write_bytes(gzip.compress((json.dumps(rows,sort_keys=True,separators=(',',':'))+'\n').encode(),mtime=0))
finally:spark.stop()
