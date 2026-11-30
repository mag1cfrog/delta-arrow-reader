"""Compare Sail's keyword lookup and complete lexer observations in two product builds."""

import argparse
import hashlib
import json
from itertools import zip_longest
from pathlib import Path
import shutil
import subprocess
from tempfile import TemporaryDirectory

SPARK = Path("crates/delta-arrow-reader-spark-sql")
PARSER = SPARK / "vendor/sail/crates/sail-sql-parser"
HERE = Path(__file__).resolve().parent


def run(args, cwd):
    result = subprocess.run(args, cwd=cwd, capture_output=True, timeout=1800)
    if result.returncode:
        messages = [s for s in result.stderr.decode(errors="replace").splitlines() if s.startswith("error")]
        raise RuntimeError("\n".join(messages[:3]) or f"{args[0]} failed ({result.returncode})")
    return result.stdout


def query_strings(node):
    if isinstance(node, dict):
        for name, value in node.items():
            if isinstance(value, str) and (name == "sql" or name.endswith("_sql")):
                yield value
            else:
                yield from query_strings(value)
    elif isinstance(node, list):
        for value in node:
            yield from query_strings(value)


def main():
    cli = argparse.ArgumentParser(description=__doc__)
    for name in ("repo", "target", "protocol", "receipt"):
        cli.add_argument(name, type=lambda p: Path(p).resolve())
    args = cli.parse_args()
    cfg = json.loads(args.protocol.read_bytes())
    product = [cfg[k] for k in ("base_product", "trial_product")]
    assert not args.receipt.exists() and not args.target.is_relative_to(args.repo)
    corpus = set()
    manifests = {}
    files = run(["git", "ls-tree", "-r", "--name-only", product[0], SPARK / "benches"], args.repo)
    for path in map(Path, files.decode().splitlines()):
        if path.name not in {"queries.json", "manifest.json", "quoted-query.json"}:
            continue
        source = run(["git", "show", f"{product[0]}:{path}"], args.repo)
        assert run(["git", "show", f"{product[1]}:{path}"], args.repo) == source
        corpus.update(query_strings(json.loads(source)))
        manifests[str(path.relative_to(SPARK))] = hashlib.sha256(source).hexdigest()
    assert corpus and manifests
    with TemporaryDirectory() as folder:
        work = Path(folder)
        sql = work / "inputs.jsonl"
        sql.write_text("".join(json.dumps(q) + "\n" for q in sorted(corpus)))
        binaries = []
        for i, revision in enumerate(product):
            tree = work / f"tree-{i}"
            run(["git", "worktree", "add", "--detach", tree, revision], args.repo)
            try:
                example = tree / PARSER / "examples/keyword_check_1561.rs"
                example.parent.mkdir(exist_ok=True)
                assert not example.exists()
                shutil.copyfile(HERE / "keyword-differential.rs", example)
                run(["cargo", "+1.96.0", "build", "--offline", "--locked", "-p", "sail-sql-parser",
                     "--example", example.stem, "--target-dir", args.target], tree / SPARK)
                binary = work / f"lexer-{i}"
                shutil.copy2(args.target / "debug/examples" / example.stem, binary)
                binaries.append(binary)
                example.unlink()
            finally:
                if example.is_file():
                    example.unlink()
                run(["git", "worktree", "remove", tree], args.repo)

        checksum = hashlib.sha256()
        keywords = lexes = 0
        with sql.open("rb") as inp1, sql.open("rb") as inp2, \
                subprocess.Popen([binaries[0]], stdin=inp1, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL) as a, \
                subprocess.Popen([binaries[1]], stdin=inp2, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL) as b:
            for left, right in zip_longest(a.stdout, b.stdout):
                if left != right:
                    a.kill()
                    b.kill()
                    raise ValueError(f"Lexer observations differ after {keywords} keyword and {lexes} SQL checks")
                checksum.update(left)
                if left.startswith(b"keyword "):
                    keywords += 1
                else:
                    assert left.startswith(b"sql ")
                    lexes += 1
            assert a.wait(timeout=120) == b.wait(timeout=120) == 0
        assert keywords > 0 and lexes == 8 * len(corpus)
        result = dict(products=product, manifests=manifests, sql_inputs=len(corpus),
                      corpus_sha256=hashlib.sha256(sql.read_bytes()).hexdigest(), keyword_checks=keywords,
                      lexer_checks=lexes, observations_sha256=checksum.hexdigest())
        args.receipt.write_text(json.dumps(result, indent=2) + "\n")
        print(keywords, "keyword checks and", lexes, "complete lexer comparisons passed")


if __name__ == "__main__":
    main()
