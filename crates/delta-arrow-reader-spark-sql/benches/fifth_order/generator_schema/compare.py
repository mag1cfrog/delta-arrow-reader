"""Compare field nullability by ordinal in the frozen #1802 replay."""
import argparse
from collections import Counter,defaultdict
import gzip
import hashlib
import json
import re
from pathlib import Path

def emit(path, data):
    raw=(json.dumps(data,sort_keys=True,separators=(",",":"))+"\n").encode()
    private_roots = (Path.home().as_posix() + "/",)
    if any(root.encode() in raw for root in private_roots):
        raise ValueError("Local path in a schema")
    path.write_bytes(gzip.compress(raw,mtime=0))

def compare(s,d,path,flags,shapes):
    def kind(t):
        return t["type"] if isinstance(t,dict) else "scalar"
    sk,dk=kind(s),kind(d)
    if sk!=dk:
        shapes.append(path)
        return
    if sk=="struct":
        a,b=s["fields"],d["fields"]
        if len(a)!=len(b):
            shapes.append(path+".fields")
        for i,(x,y) in enumerate(zip(a,b)):
            child=f"{path}.fields[{i}]"
            if x['nullable']!=y['nullable']:
                flags.append([child+".nullable",x['nullable'],y['nullable']])
            compare(x['type'],y['type'],child+".type",flags,shapes)
    elif sk=="array":
        if s["containsNull"]!=d["containsNull"]:
            flags.append([path+".containsNull",s["containsNull"],d["containsNull"]])
        compare(s["elementType"],d["elementType"],path+".elementType",flags,shapes)
    elif sk=="map":
        if s["valueContainsNull"]!=d["valueContainsNull"]:
            flags.append([path+".valueContainsNull",s["valueContainsNull"],d["valueContainsNull"]])
        for child in ("keyType","valueType"):
            compare(s[child],d[child],path+"."+child,flags,shapes)

def main():
    ap=argparse.ArgumentParser(description=__doc__)
    for arg in ("queries","registry","spark","staging","out"):
        ap.add_argument(arg,type=Path)
    args=ap.parse_args()
    qs=json.loads(args.queries.read_bytes())
    ordinary=json.loads(gzip.decompress(args.registry.read_bytes()))
    index={v["id"]:v for v in ordinary}
    assert len(qs)==len(ordinary)==1432
    def key(r):return (r["id"],r["ansi"])
    spark={key(v):v for v in json.loads(gzip.decompress(args.spark.read_bytes()))}
    staging={key(v):v for v in map(json.loads,args.staging.read_bytes().splitlines())}
    assert len(staging)==2864 and staging.keys()==spark.keys()
    matched=[];diff=[];aux=[];stats=Counter();groups=defaultdict(Counter)
    for q in qs:
        i=q["id"];hist=index[i]
        # The historic comparator hashed a canonical JSON string, including quotes.
        assert hist["sql_sha256"]==hashlib.sha256(json.dumps(q["sql"],sort_keys=True,ensure_ascii=True,separators=(',',':')).encode()).hexdigest()
        for ansi in (False,True):
            x,y=spark[i,ansi],staging[i,ansi]
            for supplementary in (False,True):
                if supplementary and 'time_enabled' not in x:continue
                ref=x['time_enabled'] if supplementary else x
                row=dict(id=i,ansi=ansi,registration=q["registration"],sql_sha256=hist['sql_sha256'],spark_status=ref['status'],staging_status=y['status'])
                if ref['status']=='ok' and y['status']=='ok':
                    flags,shapes=[],[]
                    compare(ref['schema'],y['schema'],'$',flags,shapes)
                    row.update(spark_rows=ref['rows'],staging_rows=y['rows'],status='different nullability' if flags else 'missing corresponding field' if shapes else 'all flags agree')
                    if flags or shapes:
                        # These frozen examples are self-contained. Keep the SQL with
                        # its schema pair when its literal arguments can be published.
                        if not re.search(r"(?i)aes_|secret|credential|token|password|private.key|access.key|env\s*\(|/(?:U[s]ers|h[o]me)/|'(?:[^']|''){32,}'", q["sql"]):
                            row["sql"] = q["sql"]
                        row.update(differences=flags,unpaired_paths=shapes,spark_schema=ref['schema'],staging_schema=y['schema'])
                        if not supplementary:diff.append(row)
                else:
                    row['status']='both unavailable' if ref['status']!='ok' and y['status']!='ok' else ('Spark only returns rows' if y['status']!='ok' else 'staging only returns rows')
                if supplementary:aux.append(row)
                else:
                    matched.append(row)
                    stats[row['status']]+=1;groups[q['registration']][row['status']]+=1
    assert len(matched)==2864
    args.out.mkdir(exist_ok=True,parents=True)
    emit(args.out/'fifth-1803-ordinary-nullability-differences.json.gz',diff)
    emit(args.out/'fifth-1803-ordinary-nullability-coverage.json.gz',matched)
    emit(args.out/'fifth-1803-ordinary-nullability-time-enabled.json.gz',aux)
    (args.out/'counts.json').write_text(json.dumps(dict(observations=stats,by_function=groups),sort_keys=True,indent=2)+'\n')
    print('Primary coverage',dict(stats),'supplementary',len(aux))
if __name__=='__main__':main()
