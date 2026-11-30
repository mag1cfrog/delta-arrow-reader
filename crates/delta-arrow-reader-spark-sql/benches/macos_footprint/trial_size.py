"""Compare ordinary stripped linked binaries before starting reduction timing."""

import argparse
import json
from pathlib import Path
import shutil
import subprocess
import sys

sys.dont_write_bytecode = True
from clean import command, digest, release_settings
from native import legacy_runner, strip_controls
from startup import save


def compare_cli(original, trial, snapshot, work):
    with legacy_runner("footprint/native.py") as r:
        inputs = work / "inputs"
        r["MANIFEST"]["snapshot"] = str(snapshot)
        r["write_query_inputs"](inputs)
        case, = [v for v in r["MANIFEST"]["cases"] if v["id"] == "trivial"]
        outputs = []
        versions = []
        for name, executable in (("before",original),("trial",trial)):
            probe = subprocess.run([executable, "--spark-proof-1561"], capture_output=True, timeout=120)
            assert probe.returncode == 0
            versions.append(command(work, executable, "--version").strip())
            output = work / (name + "-rows.json")
            cmd = strip_controls(r["command"](executable, case, inputs, output))
            result = subprocess.run(cmd, capture_output=True, timeout=120)
            assert result.returncode == 0
            r["success_diagnostics"](result.stderr, "query")
            outputs.append(output)
        assert versions[0] == versions[1]
        return dict(version=versions[0], native_query=r["compare"](*outputs), linked_plan="both passed")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for field in ("protocol", "baseline", "scratch", "target", "snapshot", "output"):
        parser.add_argument(field, type=lambda p: Path(p).resolve())
    args = parser.parse_args()
    cfg = json.loads(args.protocol.read_text())
    assert command(args.scratch,"git","rev-parse","HEAD").strip() == cfg["trial_proof"]
    assert not command(args.scratch,"git","status","--porcelain").strip()
    assert command(Path.cwd(),"git","status","--porcelain").strip() == ""
    base = json.loads((args.baseline/"receipt.json").read_text())
    assert base["source"] == cfg["base_proof"]
    original = args.baseline/"dar-original"
    assert digest(original) == base["original_sha256"]
    args.output.mkdir()
    flags = ["cargo","+1.96.0","build","--offline","--locked","--release","-p","delta-arrow-reader-cli",
             "--bin","dar","--target","aarch64-apple-darwin","--target-dir",str(args.target),"-j","2"]
    result = subprocess.run(flags,cwd=args.scratch,env=release_settings(),capture_output=True,timeout=5400)
    if result.returncode:
        print("\n".join(x for x in result.stderr.decode(errors="replace").splitlines() if x.startswith("error"))[:1000])
        raise RuntimeError("linked proof build failed")
    trial = args.output/"dar-original"
    shutil.copy2(args.target/"aarch64-apple-darwin/release/dar",trial)
    stripped = args.output/"dar-stripped"
    subprocess.run(["/usr/bin/strip","-o",str(stripped),str(trial)],check=True)
    size = stripped.stat().st_size
    proof = compare_cli(original,trial,args.snapshot,args.output)
    receipt = dict(base_proof=base["source"],trial_proof=cfg["trial_proof"],
                   base_original_sha256=base["original_sha256"],trial_original_sha256=digest(trial),
                   base_stripped_sha256=base["stripped_sha256"],trial_stripped_sha256=digest(stripped),
                   base_stripped_bytes=base["stripped_bytes"],trial_stripped_bytes=size,
                   delta_bytes=size-base["stripped_bytes"],ordinary_result=proof)
    save(args.output/"size.json",receipt)
    print("Stripped bytes",base["stripped_bytes"],size,"change",receipt["delta_bytes"],flush=True)


if __name__ == "__main__":
    main()
