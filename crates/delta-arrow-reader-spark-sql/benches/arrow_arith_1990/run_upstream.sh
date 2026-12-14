#!/usr/bin/env bash
# Replay #1990 against a pinned Arrow main without editing the Spark workspace.
set -euo pipefail
bench=$(cd "$(dirname "$0")" && pwd)
spark=$(cd "$bench/../.." && pwd)
rev=565d3b38d74aec989d93499da4a88c0a4a429eb4
mkdir -p "$spark/target"
trial=$(mktemp -d "$spark/target/arrow-main-1990.XXXXXXXX")
echo "Results in $trial" >&2
cd "$trial"
mkdir arrow
curl -fsSL "https://codeload.github.com/apache/arrow-rs/tar.gz/$rev" |
    tar xzf - -C arrow --strip-components=1

# Both kernels need the same array types. Use main for their entire Arrow
# dependency graph and rename the local package to disambiguate the lockfile.
fork="$spark/vendor/dependencies/arrow-arith"
mkdir -p kernel/src arith-staging
sed 's/^name = "arrow-arith"$/name = "stage-arith"/' "$fork/Cargo.toml" > arith-staging/Cargo.toml
cp -R "$fork/src" "$fork/benches" arith-staging/
cp "$spark/Cargo.lock" kernel/
cp "$bench/probe.rs" kernel/src/main.rs
cat >kernel/Cargo.toml <<'EOF'
[package]
name = "compare-arrow-arith"
version = "0.0.0"
edition = "2024"
publish = false

[workspace]

[features]
counts = []

[dependencies]
arrow-array = { path = "../arrow/arrow-array" }
arrow-schema = { path = "../arrow/arrow-schema" }
stock = { package = "arrow-arith", path = "../arrow/arrow-arith" }
staging = { package = "stage-arith", path = "../arith-staging" }

[patch.crates-io]
arrow-array = { path = "../arrow/arrow-array" }
arrow-buffer = { path = "../arrow/arrow-buffer" }
arrow-data = { path = "../arrow/arrow-data" }
arrow-schema = { path = "../arrow/arrow-schema" }
EOF

# Hold Spark's other overrides fixed, including arrow-array (#1991).
# The registry manifest avoids pulling in a second copy of Arrow's array types.
for arm in staging main patched; do
    mkdir -p "$arm/examples"
    cp "$bench/sql.rs" "$arm/examples/compare_sql_1990.rs"
    for dir in src vendor benches tests; do
        ln -s "$spark/$dir" "$arm/$dir"
    done
    cp "$spark/Cargo.lock" "$arm/"
    sed 's|path = "../delta-arrow-reader-core"|path = "../../../../delta-arrow-reader-core"|' \
        "$spark/Cargo.toml" > "$arm/Cargo.toml"
    if [[ "$arm" != staging ]]; then
        mkdir "arith-$arm"
        cp "$fork/Cargo.toml" "arith-$arm/"
        cp -R arrow/arrow-arith/{src,benches} "arith-$arm/"
        if [[ "$arm" == patched ]]; then
            cp "$fork/src/arity.rs" arith-patched/src/
        fi
        sed "s|vendor/dependencies/arrow-arith|../arith-$arm|" "$arm/Cargo.toml" > "$arm/new.toml"
        echo 'arrow-buffer = { path = "../arrow/arrow-buffer" }' >> "$arm/new.toml"
        mv "$arm/new.toml" "$arm/Cargo.toml"
    fi
    cargo +1.96.0 tree --manifest-path "$arm/Cargo.toml" -p arrow-arith --depth 1
done
cmp main/Cargo.lock patched/Cargo.lock

export CARGO_TARGET_DIR="$trial/target"
cargo +1.96.0 tree --manifest-path kernel/Cargo.toml --depth 2
cargo +1.96.0 run --manifest-path kernel/Cargo.toml --release --locked --features counts -- --upstream > allocations.csv
cargo +1.96.0 build --manifest-path kernel/Cargo.toml --release --locked
for arm in staging main patched; do
    cargo +1.96.0 build --manifest-path "$arm/Cargo.toml" --release --locked --example compare_sql_1990
    cp target/release/examples/compare_sql_1990 "sql-$arm"
done
RUST_MIN_STACK=33554432 cargo +1.96.0 test --manifest-path main/Cargo.toml --release --locked \
    --test try_numeric_arithmetic --test decimal_integer_overflow --test values_decimal \
    --test integer_div_names --test make_ym_interval --test real_delta_integration -- --test-threads=2

for run in 1 2; do
    target/release/compare-arrow-arith --upstream > "kernels-$run.csv"
    python3 "$bench/summarize.py" "kernels-$run.csv" > "summary-$run.csv"
    for arm in staging patched; do
        python3 "$bench/compare_sql.py" ./sql-main "./sql-$arm" --upstream > "vs-$arm-$run.csv"
        python3 "$bench/summarize.py" "vs-$arm-$run.csv" > "summary-vs-$arm-$run.csv"
    done
done
