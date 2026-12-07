"""Resolve BINARY operands in Spark's string function group with documented call shapes."""
import json
from pathlib import Path
from pyspark.sql import SparkSession

ROOT = Path(__file__).resolve().parent
spark = (SparkSession.builder.master("local[1]").appName("spark-binary-signatures")
         .config("spark.ui.enabled", "false").getOrCreate())
def children(expression):
    seq = expression.children()
    return [seq.apply(i) for i in range(seq.size())]

def calls():
    shapes = json.loads((ROOT / "shapes.json").read_text())
    # These aliases lower before the ordinary capture observes their input arity.
    for name in ["decode", "to_char", "to_varchar", "try_to_binary", "to_binary"]:
        shapes[name].append(["binary", "string"])
    for name, arities in sorted(shapes.items()):
        for types in arities:
            given = []
            for index, kind in enumerate(types):
                if kind == "string":
                    literal = "AB"
                    if name in ("decode", "encode") and index == 1:
                        literal = "UTF-8"
                    elif name == "collate" and index == 1:
                        literal = "UTF8_BINARY"
                    elif name in ("to_char", "to_varchar", "to_binary", "try_to_binary") and index == 1:
                        literal = "hex"
                    elif name in ("format_string", "printf") and index == 0:
                        literal = "%s"
                    given.append("'" + literal + "'")
                elif kind == "binary":
                    given.append("X'4142'")
                else:
                    given.append("CAST(NULL AS " + kind + ")")
            positions = {(i,) for i in range(len(types))}
            positions.add(tuple(i for i, t in enumerate(types) if t in ("string", "binary")))
            for target in sorted(positions):
                if target:
                    args = ["X'4142'" if i in target else v for i, v in enumerate(given)]
                    yield name, target, f"SELECT {name}({', '.join(args)}) AS result"
try:
    assert spark.version == "4.2.0"
    reg = spark._jsparkSession.sessionState().functionRegistry()
    it = reg.listFunction().iterator()
    names = {"hex", "concat", "reverse"}
    while it.hasNext():
        ident = it.next()
        if reg.lookupFunction(ident).get().getGroup() == "string_funcs":
            names.add(ident.funcName())
    assert names == set(json.loads((ROOT / "shapes.json").read_text()))
    records = {}
    for name, target, sql in calls():
        try:
            frame = spark.sql(sql)
            expr = frame._jdf.queryExecution().analyzed().projectList().apply(0).child()
            args = children(expr)
            types = [a.dataType().catalogString() for a in args]
            if any(i < len(types) and types[i] == "binary" for i in target):
                key = (name, expr.getClass().getSimpleName(), tuple(types), expr.dataType().catalogString())
                records[key] = dict(name=name, expression=key[1], inputs=types, output=key[3], sql=sql)
            elif name in ("decode","to_varchar") and len(target)==1 and target[0]==0 and len(args)>0:
                # Some RuntimeReplaceable aliases package their arguments in a single
                # sequence. Inspect the nested operands before accepting that signature.
                if "X'4142', 'UTF-8'" in sql or "X'4142', 'hex'" in sql:
                    pending=[expr]; reachable=[]
                    while pending:
                        current=pending.pop()
                        reachable.append((current.prettyName(),current.dataType().catalogString()))
                        pending.extend(children(current))
                    if ("literal","binary") in reachable:
                        key=(name,expr.getClass().getSimpleName(),("binary","string"),expr.dataType().catalogString())
                        records[key]=dict(name=name,expression=key[1],inputs=list(key[2]),output=key[3],sql=sql,nodes=reachable)
        except Exception as exc:
            if not getattr(exc, "getCondition", lambda: None)():
                raise
    (ROOT / "resolved.json").write_text(json.dumps([records[k] for k in sorted(records)], indent=2) + "\n")
finally:
    spark.stop()
