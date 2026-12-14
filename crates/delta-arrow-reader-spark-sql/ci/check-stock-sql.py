"""Run the Spark SQL decision probes against registry crates in isolation."""

from pathlib import Path
import shutil
import subprocess
import tempfile
import tomllib


SPARK = Path(__file__).resolve().parents[1]
MANIFEST = """\
[package]
name = "spark-decision-check"
version = "0.0.0"
publish = false
edition = "2024"

[workspace]

[dependencies]
arrow = { version = "=60.2.0", default-features = false }
datafusion-common = "=56.0.0"
datafusion-expr = "=56.0.0"
datafusion-physical-expr = "=56.0.0"
datafusion-physical-plan = "=56.0.0"
datafusion-spark = { version = "=56.1.0", features = ["sql"] }
futures = "0.3"

[profile.dev]
debug = 0
"""


def main():
    with tempfile.TemporaryDirectory(prefix="spark-decision-") as directory:
        work = Path(directory)
        (work / "src").mkdir()
        shutil.copyfile(SPARK / "ci" / "stock-sql-probe.rs", work / "src" / "lib.rs")
        (work / "Cargo.toml").write_text(MANIFEST, encoding="utf-8")

        # Resolve the former path overrides in a copy of the staging lockfile.
        lock = work / "Cargo.lock"
        shutil.copyfile(SPARK / "Cargo.lock", lock)
        subprocess.run(["cargo", "tree", "--depth", "1"], cwd=work, check=True)
        for package in tomllib.loads(lock.read_text(encoding="utf-8"))["package"]:
            if package["name"] == "spark-decision-check":
                continue
            if not package.get("source", "").startswith("registry+"):
                raise SystemExit(f"Expected a registry dependency for {package['name']}")
        subprocess.run(["cargo", "test", "--locked"], cwd=work, check=True)


if __name__ == "__main__":
    main()
