#!/usr/bin/env bash
# Compare both arrow-arith builds without changing the Spark workspace.
set -euo pipefail
here=$(cd "$(dirname "$0")" && pwd)
root=$(git -C "$here" rev-parse --show-toplevel)
base=6894b5e2b4d4ae44bcdf9dd909e3e35310e78b49
mkdir -p "$root/crates/delta-arrow-reader-spark-sql/target"
work=$(mktemp -d "$root/crates/delta-arrow-reader-spark-sql/target/arrow-arith-1990.XXXXXXXX")
echo "Results in $work" >&2
cd "$work"
git -C "$root" archive "$base:crates/delta-arrow-reader-spark-sql" \
    Cargo.lock vendor/dependencies/arrow-{arith,array} | tar -xf -
mkdir src
cp "$here/probe.rs" src/main.rs
cat > Cargo.toml <<'EOF'
[package]
name = "compare-arrow-arith"
version = "0.0.0"
edition = "2024"
publish = false

[workspace]
exclude = ["vendor/dependencies/arrow-arith"]

[features]
counts = []

[dependencies]
arrow-array = "=60.2.0"
arrow-schema = "=60.2.0"
stock = { package = "arrow-arith", version = "=60.2.0" }
staging = { package = "arrow-arith", path = "vendor/dependencies/arrow-arith" }

[patch.crates-io]
arrow-array = { path = "vendor/dependencies/arrow-array" }
EOF

# Resolve the extra registry copy once, starting with staging's lockfile.
export CARGO_TARGET_DIR="$work/target"
cargo +1.96.0 tree --depth 1 >&2
cargo +1.96.0 run --release --locked --features counts > counts.csv
cargo +1.96.0 build --release --locked
target/release/compare-arrow-arith > times.csv
python3 "$here/summarize.py" times.csv
