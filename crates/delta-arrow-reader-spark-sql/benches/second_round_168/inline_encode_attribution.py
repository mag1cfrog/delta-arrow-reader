"""Run the Group A generator and UTF-8 comparison with the shared full-output checks and timing schedule."""

import argparse
from pathlib import Path

import inline_encode_profile
from remaining_attribution import BENCHES, base, check, measure


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("action", choices=("check", "measure"))
    for arg in ("protocol", "ordinary", "observed", "proof", "output"):
        cli.add_argument(arg, type=lambda s: Path(s).resolve())
    args = cli.parse_args()
    cfg = base.cells.read(args.protocol)
    args.manifest = BENCHES / cfg["manifest"]
    assert base.build.digest(args.manifest) == cfg["manifest_sha256"]
    assert cfg["blocks"] == 9 and cfg["samples"] == base.cells.read(base.frozen.SCHEDULE)["samples"]["functions"]
    assert cfg["phases"] == list(inline_encode_profile.PHASES)
    builds = {role: base.source_receipt(getattr(args, role)) for role in ("ordinary", "observed")}
    assert builds["ordinary"]["source"] == cfg["ordinary"] and builds["observed"]["source"] == cfg["source"]
    assert builds["ordinary"]["role"] == "ordinary" and builds["ordinary"]["extrema_driver"] == base.build.digest(Path(base.__file__))
    assert builds["observed"]["profile_sha256"] == base.build.digest(Path(inline_encode_profile.__file__))
    if cfg.get("observe_filter_stream"):
        import inline_filter_profile
        assert builds["observed"]["filter_profile_sha256"] == base.build.digest(Path(inline_filter_profile.__file__))
    if args.action == "check":
        check(args, cfg, builds)
    else:
        measure(args, cfg, builds)
