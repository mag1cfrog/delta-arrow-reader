"""List mismatched integer leaves and Arrow-only integer types from the ordinary replay."""
import collections
import gzip
import json
from pathlib import Path

INTEGERS = {"tinyint","smallint","int","bigint","uint8","uint16","uint32","uint64"}
def leaves(t, path):
    if isinstance(t,str):
        yield path,t
    elif t[0]=="array":
        yield from leaves(t[1],path+".element")
    elif t[0]=="map":
        yield from leaves(t[1],path+".key")
        yield from leaves(t[2],path+".value")
    elif t[0]=="struct":
        for name,kind in t[1]:
            yield from leaves(kind,path+"."+name)
    else:
        raise ValueError("unknown nested type")

def review(path):
    data=json.load(gzip.open(path))
    found=[]
    types=collections.Counter()
    for q in data:
        for m in q["modes"]:
            expected=dict(item for i,t in enumerate(m.get("spark_types",[])) for item in leaves(t,str(i)))
            for i,t in enumerate(m.get("staging_types",[])):
                for field,kind in leaves(t,str(i)):
                    types[kind]+=1
                    spark=expected.get(field)
                    if kind.startswith("uint") or (spark in INTEGERS and kind in INTEGERS and spark!=kind):
                        found.append(dict(id=q["id"],ansi=m["ansi"],field=field,spark=spark,staging=kind))
    return dict(statements=len(data),modes=sum(len(o["modes"]) for o in data),
                staging_leaf_counts=dict(sorted(types.items())),integer_differences=found)
if __name__=="__main__":
    root=Path(__file__).resolve().parent
    source=root.parents[2]/"benches/fourth_order/registration_review/ordinary-results.json.gz"
    (root/"integer-audit.json").write_text(json.dumps(review(source),indent=2)+"\n")
