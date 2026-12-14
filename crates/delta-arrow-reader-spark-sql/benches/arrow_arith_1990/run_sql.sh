#!/usr/bin/env bash
# Compare the active Spark crate against an otherwise identical registry build.
set -euo pipefail
bench=$(cd "$(dirname "$0")" && pwd)
cd "$bench/../.."
mkdir -p target
trial=$(mktemp -d "$PWD/target/sql-1990.XXXXXXXX")
echo "Results in $trial" >&2
mkdir "$trial/examples"
cp "$bench/sql.rs" "$trial/examples/compare_sql_1990.rs"
for dir in src vendor benches tests; do
    ln -s "$PWD/$dir" "$trial/$dir"
done
cp Cargo.lock "$trial"
sed 's|path = "../delta-arrow-reader-core"|path = "../../../delta-arrow-reader-core"|' Cargo.toml > "$trial/Cargo.toml"
cd "$trial"
export CARGO_TARGET_DIR="$trial/target"
cargo +1.96.0 build --release --locked --example compare_sql_1990
cp target/release/examples/compare_sql_1990 fork
grep -q '^arrow-arith = { path' Cargo.toml
sed '/^arrow-arith = { path/d' Cargo.toml > stock.toml
mv stock.toml Cargo.toml
cargo +1.96.0 tree -i arrow-arith --depth 1
cargo +1.96.0 build --release --locked --example compare_sql_1990
cp target/release/examples/compare_sql_1990 stock
python3 "$bench/compare_sql.py" ./stock ./fork > sql.csv
