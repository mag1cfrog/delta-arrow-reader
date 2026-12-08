"""Compare documented scalar call shapes with a literal untyped NULL in one position."""
from pathlib import Path
import json,gzip
from pyspark.sql import SparkSession
root=Path(__file__).resolve().parent
spark=(SparkSession.builder.master("local[1]").appName("untyped-null-return-types")
       .config("spark.ui.enabled","false").config("spark.sql.shuffle.partitions","1")
       .config("spark.sql.session.timeZone","UTC").getOrCreate())
def write(records,name):
 (root/name).write_bytes(gzip.compress((json.dumps(records,sort_keys=True,separators=(',',':'))+'\n').encode(),mtime=0))
try:
 assert spark.version=="4.2.0"
 inputs=json.load(gzip.open(root/'manifest.json.gz'))
 records=[];summary=[]
 for ansi in [False,True]:
  spark.conf.set("spark.sql.ansi.enabled",str(ansi).lower())
  for i,r in enumerate(inputs):
   # All statements select a built-in scalar over literals and contain one untyped NULL.
   case=dict(**r,ansi=ansi)
   try:
    df=spark.sql(r["sql"]);kind=df.schema[0].dataType.simpleString()
    if kind=="void":status="spark_void"
    else:
     rows=df.take(2)
     if len(rows)==1 and rows[0][0] is None:
      status="typed_null";records.append(dict(**case,type=kind,rows=[None]))
     else:status="not_one_null"
   except Exception as e:
    status="spark_error"
   summary.append(dict(index=i,ansi=ansi,status=status))
 write(records,'spark.json.gz');write(summary,'screen.json.gz')
finally:
 spark.stop()
