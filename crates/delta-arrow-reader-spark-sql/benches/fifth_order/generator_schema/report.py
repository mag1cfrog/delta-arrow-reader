"""Write counts for the #1802 schema replay from the checked comparison records."""
import argparse
from collections import Counter
import gzip
import json
from pathlib import Path

def archive(path):
    return json.loads(gzip.decompress(path.read_bytes()))

def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('results',type=Path)
    parser.add_argument('source')
    args=parser.parse_args()
    p=args.results
    stem='fifth-1803-ordinary-nullability-'
    coverage=archive(p/(stem+'coverage.json.gz'))
    diff=archive(p/(stem+'differences.json.gz'))
    aux=archive(p/(stem+'time-enabled.json.gz'))
    assert len(coverage)==2864
    assert all('spark_schema' in r and 'staging_schema' in r for r in diff)
    counts=Counter(r['status'] for r in coverage)
    eligible=[r for r in coverage if r['spark_status']==r['staging_status']=='ok']
    different=[r for r in diff if r['differences']]
    no_pair=[r for r in diff if r['unpaired_paths']]
    functions=sorted({r['registration'] for r in coverage})
    def groups(rows):return Counter((r['registration'],r['ansi']) for r in rows)
    comparable,flags,shapes=map(groups,(eligible,different,no_pair))
    md=['# Field nullability in the #1802 ordinary replay','',
        'Apple Silicon, native macOS. MacBook Pro Mac14,6, Apple M2 Max, 32 GiB, macOS 26.7.3.','',
        f'Staging `{args.source}`. Reference: Spark 4.2.0, UTC. The replay uses all 1,432 frozen statements in each ANSI mode. '
        f'Both engines returned rows for {len(eligible):,} observations. Among them, {len(different):,} had a different nullability flag '
        f'and {len(no_pair):,} had a nested path or field without a counterpart. The flag differences affect {len({r["id"] for r in different})} distinct SQL examples across {len({r["registration"] for r in different})} registrations.','',
        '| Primary verdict | ANSI off | ANSI on |','| --- | ---: | ---: |']
    for name in sorted(counts):
        pair=[sum(r['status']==name and r['ansi']==a for r in coverage) for a in (False,True)]
        md.append(f'| {name} | {pair[0]} | {pair[1]} |')
    md+=['','## Calls with different field flags or unmatched structure','',
         'Each count is one SQL example in one ANSI mode, regardless of how many fields differ. '
         'The compressed list identifies each example by its #1802 ID and the digest of its frozen SQL. It contains the SQL, both schemas and every differing path. '
         'Comparison uses field ordinal, including struct children, array element nullability and map value nullability. '
         'Expression-derived column labels and uncommon names are represented by their ordinal. The reported types and nullability flags retain their engine values.','',
         '| Registration | Comparable off / on | Different flags off / on | Unmatched paths off / on |',
         '| --- | ---: | ---: | ---: |']
    for reg in functions:
        if not any(flags[reg,mode]+shapes[reg,mode] for mode in (False,True)):continue
        def pair(rows):return f'{rows[reg,False]} / {rows[reg,True]}'
        md.append(f'| `{reg}` | {pair(comparable)} | {pair(flags)} | {pair(shapes)} |')
    ac=Counter(r['status'] for r in aux)
    md+=['','## TIME-enabled observations','',
         f'The separate TIME-enabled capture contains {len(aux)} observations. '
         +' / '.join(f'{v} {k}' for k,v in sorted(ac.items()))+'.',
         '',f'[Both schemas and different paths]({stem}differences.json.gz) | [All primary observations]({stem}coverage.json.gz) | [TIME-enabled comparisons]({stem}time-enabled.json.gz)','']
    (p/(stem+'replay.md')).write_text('\n'.join(md))

if __name__=='__main__':main()
