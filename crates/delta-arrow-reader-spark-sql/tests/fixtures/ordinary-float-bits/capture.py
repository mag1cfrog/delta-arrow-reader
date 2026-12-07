"""Capture the executed DOUBLE bits of the documented statistics and COT."""
import json
import struct
from pathlib import Path
from pyspark.sql import SparkSession

def main():
    root=Path(__file__).resolve().parent
    spark=(SparkSession.builder.master("local[1]").appName("documented-double-bits")
           .config("spark.ui.enabled","false").config("spark.sql.shuffle.partitions","1").getOrCreate())
    try:
        assert spark.version=="4.2.0"
        out=[]
        for ansi in [False,True]:
            spark.conf.set("spark.sql.ansi.enabled",str(ansi).lower())
            for q in json.loads((root/"queries.json").read_bytes()):
                df=spark.sql(q["sql"])
                assert df.schema[0].dataType.simpleString()=="double"
                bits=[struct.pack(">d",row[0]).hex() for row in df.collect()]
                out.append(dict(id=q["id"],ansi=ansi,type="double",bits=bits))
        (root/"spark-macos.json").write_text(json.dumps(out,indent=2)+"\n")
    finally:
        spark.stop()
if __name__=="__main__":
    main()
