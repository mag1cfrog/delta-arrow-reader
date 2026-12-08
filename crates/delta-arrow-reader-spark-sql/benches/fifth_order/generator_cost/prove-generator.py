"""Prove complete generated rows and input controls on a source-bound release."""
import argparse,importlib.util,json,sys,tempfile,time
from pathlib import Path
def main():
    cli=argparse.ArgumentParser(description=__doc__)
    for name in ('benches','manifest','builds','output'):cli.add_argument(name,type=Path)
    cli.add_argument('source');cli.add_argument('causes',nargs='+',type=int)
    args=cli.parse_args()
    base=args.benches/'fifth_order/ordinary_cost'
    spec=importlib.util.spec_from_file_location('ordinary_proof',base/'prove.py')
    mod=importlib.util.module_from_spec(spec);spec.loader.exec_module(mod)
    binary=args.builds/args.source/'proof/functions'
    receipt=json.loads(binary.with_name('receipt.json').read_bytes())
    assert receipt['source']==args.source and receipt['binaries']['functions']==mod.digest(binary)
    assert receipt['proof_adapter_sha256']==mod.digest(args.benches/'macos_closing/function_proof.py')
    out=args.output/args.source;out.mkdir(parents=True,exist_ok=True)
    coverage=json.loads(args.manifest.with_name('source-cases.json').read_bytes())
    ids={c['id'] for c in coverage if set(c['causes'])&set(args.causes)}
    with mod.legacy_runner('functions/run.py') as runner:
        for c in json.loads(args.manifest.read_bytes())['functions']:
            name=c['id']
            if name not in ids:continue
            dest=out/(name+'.json')
            if dest.exists():
                done=json.loads(dest.read_bytes())
                assert done['source']==args.source and done['statement']==c and done['binary_sha256']==receipt['binaries']['functions']
                continue
            with tempfile.TemporaryDirectory(dir=out) as tmp:
                proof=mod.observe(binary,c,args.manifest,Path(tmp)/'proof',time.monotonic()+320,runner)
            for v in proof['outcomes'].values():v.pop('error',None)
            proof['eligibility']={k:v for k,v in proof['eligibility'].items() if k in ('class','status')}
            proof['projection_outcomes']=mod.projection_proof(binary,c,out,runner,receipt['binaries']['functions'])
            data=dict(id=name,source=args.source,statement=c,binary_sha256=receipt['binaries']['functions'],**proof)
            dest.write_text(json.dumps(data,sort_keys=True,separators=(',',':'))+'\n')
            print('Checked output and projection',name,flush=True)
if __name__=='__main__':main()
