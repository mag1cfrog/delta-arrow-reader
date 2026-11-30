"""Run the same parser observations against registry and path packages in one binary."""

import argparse
from pathlib import Path
import shutil
import subprocess

parser = argparse.ArgumentParser(description=__doc__)
parser.add_argument("work", type=lambda p: Path(p).resolve())
args = parser.parse_args()
here = Path(__file__).resolve().parent
crate = here.parents[1] / "vendor/dependencies/chumsky"
args.work.mkdir()
source = args.work / "src"
source.mkdir()
shutil.copyfile(here / "chumsky-differential.rs", source / "main.rs")
manifest = f'''[package]
name = "dar-parser-finalization-proof"
version = "0.1.0"
edition = "2024"

[dependencies]
old-parser = {{ package = "chumsky", version = "=0.12.0", default-features = false, features = ["pratt"] }}
new-parser = {{ package = "chumsky", path = "{crate}", default-features = false, features = ["pratt"] }}
'''
(args.work / "Cargo.toml").write_text(manifest)
result = subprocess.run(["cargo", "+1.96.0", "run", "--offline", "--quiet"], cwd=args.work,
                        capture_output=True, text=True, timeout=600)
if result.returncode:
    print("\n".join(line for line in result.stderr.splitlines() if line.startswith("error"))[:1200])
    raise SystemExit(result.returncode)
print(result.stdout.strip())
