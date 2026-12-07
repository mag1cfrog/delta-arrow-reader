import json, struct
from pathlib import Path
from pyspark.sql import SparkSession

root=Path(__file__).resolve().parent
spark=SparkSession.builder.master("local[1]").appName("moment-operations").config("spark.ui.enabled","false").getOrCreate()
def seq(s):
    it=s.iterator()
    while it.hasNext():
        yield it.next()
def walk(expr):
    yield expr
    for child in seq(expr.children()):
        yield from walk(child)
def bits(x):
    return struct.pack('>d',x).hex()
try:
    assert spark.version=="4.2.0"
    records={}
    for query in json.loads((root/'queries.json').read_bytes()):
        if query["id"].startswith("window."): continue
        fn=query["registration"].rsplit('.',1)[1]
        frame=spark.sql(query["sql"]);plan=frame._jdf.queryExecution().analyzed()
        if fn=="cot":
            jvm=spark._jvm
            records[fn]={name:bits(value) for name,value in [
                ("math_tan",jvm.java.lang.Math.tan(1.0)),("strict_tan",jvm.java.lang.StrictMath.tan(1.0)),
                ("math_cot",1/jvm.java.lang.Math.tan(1.0)),("strict_cot",1/jvm.java.lang.StrictMath.tan(1.0)),
                ("spark_cot",frame.collect()[0][0])]}
        else:
            agg=next(node.aggregateFunction() for e in seq(plan.expressions()) for node in walk(e) if node.getClass().getSimpleName()=="AggregateExpression")
            records[fn]=dict(update=[e.sql() for e in seq(agg.updateExpressions())],
                merge=[e.sql() for e in seq(agg.mergeExpressions())],evaluate=agg.evaluateExpression().sql(),
                initial=[e.sql() for e in seq(agg.initialValues())])
    (root/'spark-operations.json').write_text(json.dumps(records,indent=2)+'\n')
finally:
    spark.stop()
