# NULLIF attribution for the 84 group A rows

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB. Apple Silicon, native macOS 26.7.3 (25G342).

At staging `9ee95974e27cb548df32d14cd55d3bbe9f108774`, the ordinary release was slower than native in 82 of the 84 inventory rows. The remaining two rows select a nonzero literal on the right with 8,192-row batches and ANSI on. The half-null case had a gap of 12,084 ns against a 12,896 ns floor. The sparse case had a gap of 11,375 ns against a 13,604.5 ns floor. Both are not resolvable on Apple Silicon at these floors.

## Apple Silicon, native macOS

Times are ns per 262,144-row statement. The range in each row includes only ordinary cells above their native A/A floor. The [inventory table](second-round-620-group-a-inventory.csv) gives each Spark time, native time, gap, floor, inclusive span excess and call count.

| Statement shape | Inventory rows | Slower | Paired ordinary gap | Native A/A floor |
| --- | ---: | ---: | ---: | ---: |
| computed_right | 16 | 16 | 94,709 to 242,791.5 | 7,416.5 to 43,146 |
| computed_left | 18 | 18 | 92,312.5 to 247,333.5 | 18,312.5 to 57,041.5 |
| columns | 18 | 18 | 88,228.5 to 221,125 | 5,062.5 to 29,750.5 |
| column_zero | 18 | 18 | 44,229 to 185,708 | 875.5 to 25,542 |
| scalar_column | 6 | 6 | 75,750 to 85,562.5 | 18,271 to 35,291.5 |
| column_nonzero | 8 | 6 | 81,021 to 95,083.5 | 12,312.5 to 20,229 |

## Three named causes

1. **Normalization for a right-hand zero literal.** All 18 column-zero rows materialize a normalized left DOUBLE array before equality. Its measured excess is 42,166.5 to 64,478 ns per statement, with floors from 897.5 to 10,479 ns. Both signs of zero match and NaNs remain unequal to a zero literal. Compare a guarded call to the existing Spark zero-detection and validity kernel with the ordinary binary NULLIF path. Keep the original left values and the ordinary path for other types and operands. The comparison uses a known scalar zero without scanning the input to decide whether it contains exceptional values.

2. **Rebuilding a one-column output batch.** Spark restores the output name with an extra ProjectionExec after evaluating NULLIF. In each of the 82 rows with an ordinary gap the single-column projection span also exceeds its floor. Across batch sizes 1,024, 8,192 and 262,144, its median excess is 21,589, 2,729.5 and 84 ns per statement. The output layer receives an owned batch, evaluates column zero, copies its array reference into a new vector and constructs a batch. Compare passing the owned column vector to Arrow's checked batch constructor at this one built-in NULLIF output. Preserve both plan nodes, their metrics, the partition tree and the prefix-error path. The observation times the outer projector after it receives input.

3. **Temporal lookups for two DOUBLE arrays.** In the 52 two-column or computed-operand rows the Spark kernel checks for a nanosecond cast and a temporal comparison type even though both runtime arrays are DOUBLE. Neither lookup can select a conversion. Their combined span is 62.5 to 7,926 ns, against floors of 20.5 to 994.5 ns. Compare skipping only these two lookups when both inputs are physical DOUBLE arrays. Leave the common comparison-type lookup and the scalar, temporal and mixed-type paths in place.

The [trial register](../second_round_168/620-group-a-causes.json) binds each cause to the inventory cells where both the ordinary and routine gaps exceeded their floors. Targets overlap. Each candidate must pass its own paired comparison.

## Other observed work

Two-array normalization remains the largest recurring kernel cost in the columns and computed shapes. The first round compared a fused DOUBLE equality kernel and a scan for zero or NaN. Group B compared buffer reuse for computed-right normalization and a native-kernel rewrite for a nonzero left literal. Their decisions and branches stand. The fresh routine table separates the two operands and also charges the native kernel for its own equality and validity work. The native delegate time includes that work.

The computed-right shape check ran on the 11 sparse and half-null inventory rows, with median excesses of 4,967.75, 666 and 42 ns by increasing batch size. It did not run on the five no-null rows. The two temporal lookups cost more at each batch size and recur across all three two-array shapes. The register uses the three-cause limit for this function.

Times for dispatch, the UDF and its child operations overlap. The observer adds clock and counter overhead. The ordinary elapsed rows decide the wall-clock gap. The per-operation times localize work in the separately observed build and must not be added to estimate a product speedup.

Both releases agreed in 270 complete checks of values, NULLs, Float64 result types, executed schemas, input and output batches, partitions and the NULLIF formula. The Mac stayed on mains with the lid open throughout all nine blocks.

[Protocol](../second_round_168/620-group-a.md), [elapsed costs](second-round-620-group-a-elapsed.csv), [21 routine spans](second-round-620-group-a-routines.csv), [43,740 raw samples](second-round-620-group-a-samples.jsonl.gz), [typed checks](second-round-620-group-a-proof.json.gz) and [session and power](second-round-620-group-a-session.json.gz). [First-round outcome](nullif-620-macos-round.md) and [group B outcome](second-round-620-literal-column-nullif.md).
