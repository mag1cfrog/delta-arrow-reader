#!/usr/bin/env bash
# Benchmark both Arrow overrides on 60.2.0 and the formatter on upstream main.
set -euo pipefail
bench=$(cd "$(dirname "$0")" && pwd)
repo=$(git -C "$bench" rev-parse --show-toplevel)
spark=crates/delta-arrow-reader-spark-sql
base=ba3e3d168ede52bf981aad93b0411a4c3a2f586d
arrow=013a4bbac6ada1f63a2782b2d4ec0160c200fc3e
driver=eaf0d5c8caefd765a696550e429c5c116a723200
sql="$spark/benches/arrow_arith_1990/sql.rs"
mkdir -p "$repo/$spark/target"
trial=$(mktemp -d "$repo/$spark/target/array-1991.XXXXXXXX")
echo "Results in $trial" >&2
cd "$trial"
mkdir src arrow-src
git -C "$repo" archive "$base" | tar -xf - -C src
curl -fsSL "https://codeload.github.com/apache/arrow-rs/tar.gz/$arrow" |
    tar -xzf - -C arrow-src --strip-components=1
# Reuse the SQL driver from #2083, even if its branch is absent locally.
if ! git -C "$repo" show "$driver:$sql" >sql.rs 2>/dev/null; then
    curl -fsSL "https://raw.githubusercontent.com/mag1cfrog/delta-arrow-reader/$driver/$sql" -o sql.rs
fi
python3 - <<'PY'
import hashlib
from pathlib import Path
if hashlib.sha256(Path("sql.rs").read_bytes()).hexdigest() != "4bf52ceb907123955b6c8cf50733496d6d2b84a0c9512be3b38e7f88f576d498":
    raise SystemExit("Unexpected #2083 SQL driver")
PY

source="$trial/src/$spark"
arms=(release-fork release-stock main-fork main-stock registry-fork registry-stock)
for arm in "${arms[@]}"; do
    mkdir -p "$arm/examples"
    cp sql.rs "$arm/examples/sql_1991.rs"
    for dir in src vendor tests benches; do
        ln -s "$source/$dir" "$arm/$dir"
    done
    cp "$source/Cargo.lock" "$arm/"
    sed 's|path = "../delta-arrow-reader-core"|path = "../src/crates/delta-arrow-reader-core"|' \
        "$source/Cargo.toml" >"$arm/Cargo.toml"
    if [[ "$arm" == registry-* ]]; then
        # Check the interaction with #1990 on published Arrow.
        sed '/^arrow-arith = { path/d' "$arm/Cargo.toml" > "$arm/new.toml"
        mv "$arm/new.toml" "$arm/Cargo.toml"
    fi
    if [[ "$arm" == release-stock || "$arm" == registry-stock ]]; then
        sed '/^arrow-array = { path/d' "$arm/Cargo.toml" > "$arm/new.toml"
        mv "$arm/new.toml" "$arm/Cargo.toml"
    elif [[ "$arm" == main-* ]]; then
        cp -R arrow-src "arrow-$arm"
        if [[ "$arm" == main-fork ]]; then
            cp "$source/vendor/dependencies/arrow-array/src/arithmetic.rs" "arrow-$arm/arrow-array/src/"
        fi
        sed -e "s|vendor/dependencies/arrow-array|../arrow-$arm/arrow-array|" \
            -e "s|vendor/dependencies/arrow-arith|../arrow-$arm/arrow-arith|" \
            "$arm/Cargo.toml" > "$arm/new.toml"
        mv "$arm/new.toml" "$arm/Cargo.toml"
        for lib in arrow-data arrow-buffer arrow-schema; do
            echo "$lib = { path = \"../arrow-$arm/$lib\" }" >> "$arm/Cargo.toml"
        done
    fi
    cargo +1.96.0 tree --manifest-path "$arm/Cargo.toml" -p arrow-arith@60.2.0 --depth 1
done
cmp main-fork/Cargo.lock main-stock/Cargo.lock

export RUST_MIN_STACK=33554432
for arm in "${arms[@]}"; do
    export CARGO_TARGET_DIR="$trial/target-$arm"
    cargo +1.96.0 build --manifest-path "$arm/Cargo.toml" --release --locked --example sql_1991
    cp "$CARGO_TARGET_DIR/release/examples/sql_1991" "sql-$arm"
    # Reuse the Arrow library built for this configuration.
    deps="$CARGO_TARGET_DIR/release/deps"
    libs=("$deps"/libarrow-*.rlib)
    [[ ${#libs[@]} == 1 ]]
    rustc +1.96.0 --edition=2024 -C opt-level=3 -C codegen-units=16 -L "dependency=$deps" \
        --extern arrow="${libs[0]}" "$bench/kernels.rs" -o "kernels-$arm"
    "./kernels-$arm" --check
    if [[ "$arm" != main-* ]]; then
        cargo +1.96.0 test --manifest-path "$arm/Cargo.toml" --release --locked \
            --test try_numeric_arithmetic --test decimal_integer_overflow --test values_decimal \
            --test integer_div_names --test make_ym_interval --test real_delta_integration -- --test-threads=2
    fi
done

for run in 1 2; do
    for suite in sql kernels; do
        for pair in release arith combined registry main; do
            csv="$pair-$suite-$run.csv"
            python3 "$bench/compare.py" "$suite" "$pair" >"$csv"
            python3 "$bench/compare.py" summary "$csv" >"summary-$csv"
        done
    done
done
