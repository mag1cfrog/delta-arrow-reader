"""Compare the canonical and batch-clock drivers on the frozen SF1 timestamp inputs."""
from pathlib import Path
import argparse
import sys
import time

sys.dont_write_bytecode = True
import closing_statement_history as history
from statements import archive, cells, check_host, digest, emit, session, source_receipt

ARMS = (("original", "before"), ("final", "after"), ("final", "a"), ("final", "b"))


def measure(args, cfg, paths, builds):
    proof = cells.read(args.proof / "proof.json")
    assert proof["builds"] == builds and proof["protocol_sha256"] == digest(args.protocol)
    admitted = [cell for cell in cfg["cells"] if cell["label"] not in proof["excluded"]]
    exclusions = set(proof["excluded"])
    assert all(not any(other["id"] == cell["id"] and other["label"] in exclusions for other in admitted)
               for cell in cfg["cells"] if cell["label"] in exclusions)
    order = [(cell, kind, source, arm) for cell in admitted
             for kind in ("ordinary", "profile") for source, arm in ARMS]
    args.output.mkdir()
    roots = ((args.output, "SESSION"), (args.fixture, "FIXTURE"), (history.BENCHES, "BENCHES"), (Path.home(), "LOCAL_ROOT"))
    with session(args.protocol) as host, archive(args.output / "samples.jsonl.gz") as raw:
        emit(raw, dict(kind="session", **host, releases=builds, protocol_sha256=digest(args.protocol),
                       proof_sha256=digest(args.proof / "proof.json"), excluded=proof["excluded"]), roots)
        limit = time.monotonic() + cfg["session_seconds"]
        for block in range(1, 10):
            for cell, kind, source, arm in (order if block % 2 else reversed(order)):
                check_host()
                release = source if kind == "ordinary" else source + "-profile"
                out = args.output / str(block) / cell["label"] / kind / arm
                status, rows = cells.process(paths[release], cell, 9, out,
                                             {"snapshot": args.fixture / "delta-snapshot"}, limit, block)
                emit(raw, dict(kind="process", block=block, build=kind, source=source, arm=arm,
                               cell=cell, status=status, records=rows), roots)
                assert status == "ok" and len(rows) == 1
                values = rows[0]["samples"]
                assert len(values) == 9 and all(s["rows"] == cell["expected_rows"] for s in values)
                for sample in values:
                    if kind == "profile":
                        timer, empty = sample["timestamp_phases"]
                        assert timer[1:] == empty[1:]
                        if cell["configuration"] != "native":
                            assert timer[1] > 0 and timer[2] == sample["rows"]
                        else:
                            assert timer == empty == [0, 0, 0]


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=("preflight", "measure"))
    for arg in ("protocol", "binding", "fixture", "reference", "proof", "output"):
        parser.add_argument(arg, type=lambda p: Path(p).resolve())
    args = parser.parse_args()
    cfg = cells.read(args.protocol)
    paths = {k: Path(v) for k, v in cells.read(args.binding).items()}
    builds = {k: source_receipt(v) for k, v in paths.items()}
    assert builds.keys() == cfg["versions"].keys()
    for key, receipt in builds.items():
        assert receipt["source"] == cfg["versions"][key] and receipt["profile"] == "release"
        assert receipt["binaries"]["execution"] == digest(paths[key] / "execution")
        if key.endswith("-profile"):
            assert receipt["timestamp_observer_sha256"] == digest(Path(__file__).with_name("closing_timestamp_observer.py"))
    assert digest(args.fixture / "fixture-proof.json") == cfg["fixture_sha256"]
    assert all(digest(history.BENCHES / path) == expected for path, expected in cfg["inputs"].items())
    (history.preflight if args.action == "preflight" else measure)(args, cfg, paths, builds)
