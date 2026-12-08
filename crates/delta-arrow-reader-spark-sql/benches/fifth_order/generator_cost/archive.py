"""Retain the checked samples, power history and decisions for a generator session."""
import argparse
import gzip
import importlib.util
import json
from pathlib import Path
import tempfile

HERE = Path(__file__).resolve().parent
BENCHES = HERE.parents[1]

def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("work", type=Path)
    parser.add_argument("cause", type=int)
    parser.add_argument("attempt", type=int)
    args = parser.parse_args()
    src = BENCHES / "fifth_order/ordinary_cost/archive_pair.py"
    spec = importlib.util.spec_from_file_location("ordinary_archive", src)
    ordinary = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(ordinary)
    # Reuse the original reconstruction of every arm from raw samples. Its
    # fixed #1804 output names stay in a temporary directory.
    with tempfile.TemporaryDirectory(dir=args.work) as scratch:
        ordinary.BENCHES = Path(scratch)
        out = ordinary.BENCHES / "reports"
        out.mkdir()
        ordinary.archive(args.work.resolve(), args.cause, args.attempt)
        files = {f.name: f.name.replace("fifth-1804-ordinary-cost-", "fifth-1803-generator-cost-") for f in out.iterdir()}
        for old, new in files.items():
            source = out / old
            target = BENCHES / "reports" / new
            if old.endswith("-receipt.json.gz"):
                receipt = json.loads(gzip.decompress(source.read_bytes()))
                for name in ("sample_archive", "unfinished_samples"):
                    if name in receipt:
                        receipt[name] = files[receipt[name]]
                ordinary.emit_gzip(target, receipt)
            else:
                target.write_bytes(source.read_bytes())

if __name__ == "__main__":
    main()
