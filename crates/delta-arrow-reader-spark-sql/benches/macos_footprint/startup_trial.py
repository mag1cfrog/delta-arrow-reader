"""Pair two linked proofs with fresh-process samples and an A/A floor for each."""

import argparse
import json
from pathlib import Path
from statistics import median
import subprocess
import sys
from types import SimpleNamespace
from unittest.mock import patch

sys.dont_write_bytecode = True
import startup
from clean import digest
from native import paired


def decisions(samples, builds, cases):
    assert set(builds) == {"linked","candidate"}
    results=[]
    for case in cases:
        process = {}
        for build in builds:
            for arm in startup.ARMS:
                blocks=[]
                for block in range(1,10):
                    retained=[r["elapsed_ns"] for r in samples if
                              (r["case"],r["build"],r["arm"],r["block"])==(case,build,arm,block)]
                    assert len(retained)==3
                    blocks.append(median(retained))
                process[build,arm]=blocks
        compare=dict(before=process["linked","primary"],after=process["candidate","primary"])
        floors={b:paired(dict(**compare,a=process[b,"aa-first"],b=process[b,"aa-second"]),9)
                for b in builds}
        result=max(floors.values(),key=lambda r:r["floor"]).copy()
        results.append(dict(case=case,units="ns",**result,
                            base_floor=floors["linked"]["floor"],trial_floor=floors["candidate"]["floor"]))
    return results


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=["prepare","measure"])
    for field in ("protocol","builds","baseline","size","target","scratch","snapshot","output"):
        parser.add_argument(field,type=lambda p:Path(p).resolve())
    args=parser.parse_args()
    cfg=json.loads(args.protocol.read_text())
    if args.action=="prepare":
        receipt=json.loads((args.size/"size.json").read_text())
        assert receipt["delta_bytes"]<0 and receipt["trial_proof"]==cfg["sources"]["candidate"]
        assert receipt["base_proof"]==cfg["sources"]["linked"]
        args.builds.mkdir()
        (args.builds/"linked").symlink_to(args.baseline,target_is_directory=True)
        cand=args.builds/"candidate";cand.mkdir()
        (cand/"dar-original").symlink_to(args.size/"dar-original")
        (cand/"target").symlink_to(args.target,target_is_directory=True)
        startup.save(cand/"receipt.json",dict(source=receipt["trial_proof"],
                     original_sha256=receipt["trial_original_sha256"],stripped_sha256=receipt["trial_stripped_sha256"],
                     stripped_bytes=receipt["trial_stripped_bytes"]))
        startup.prepare(SimpleNamespace(sources=[args.scratch],builds=args.builds),
                        {**cfg,"sources":{"candidate":receipt["trial_proof"]}})
        assert subprocess.run([cand/"dar-startup","--spark-proof-1561"],capture_output=True,
                              timeout=120).returncode==0
    else:
        assert cfg["blocks"]==9 and cfg["startup_repeats"]==3
        with patch.object(startup,"compare",decisions):
            startup.measure(args,cfg)


if __name__=="__main__":
    main()
