"""Build the two statement drivers with the floor study's three sample counts."""
import argparse
from pathlib import Path
import sys

BENCHES = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(BENCHES / "macos_baseline"))
import build


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("source")
    for name in ("checkout", "target", "output"):
        cli.add_argument(name, type=Path)
    args = cli.parse_args()
    original = 'assert!((3..=9).contains(&count), "retained sample count must be in 3..=9");'
    replacement = 'assert!(matches!(count, 9 | 36 | 144), "expected 9, 36 or 144 samples");'
    assert build.SAMPLES.count(original) == 1
    build.SAMPLES = build.SAMPLES.replace(original, replacement)
    build.build(args.source, args.checkout.resolve(), args.target.resolve(), args.output.resolve(),
                ("planning", "planning_attribution", "nullif_620"))
