# NULLIF zero-literal comparison with the original all-NULL exit

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB, native macOS 26.7.3 (25G342).

## Apple Silicon, native macOS

Nine blocks completed in one native session. The 7,884 processes retained 978,804 observations with no power transition. The focus test and all 216 complete IPC comparisons passed. The proof records 24 changed Spark plans. The ordinary NULLIF control plans are unchanged.

Both ANSI configurations of all nine targets improved beyond their own A/A floors by 42,708.5 to 130,729 ns per statement. The earlier nonzero control is within its floor. Five all-NULL controls are within their floors and one is faster. All native controls pass. The two ordinary DOUBLE readings above their floors are build-layout shifts after the execution-path comparison below. The candidate passes the paired rule.

| Statement | Mode | Before | After | Paired change | A/A floor | Judgment |
| --- | --- | ---: | ---: | ---: | ---: | --- |
| nullif-column_zero-sparse-1024 | spark-off | 463,333.00 | 339,209.00 | -126,042.00 | 4,729.50 | faster |
| nullif-column_zero-sparse-1024 | spark-on | 453,250.00 | 323,229.00 | -130,729.00 | 8,594.00 | faster |
| nullif-column_zero-half-1024 | spark-off | 423,021.00 | 303,646.00 | -121,105.00 | 6,531.25 | faster |
| nullif-column_zero-half-1024 | spark-on | 465,208.00 | 338,708.00 | -124,334.00 | 6,666.50 | faster |
| nullif-column_zero-none-1024 | spark-off | 429,291.50 | 303,854.00 | -126,854.50 | 11,072.50 | faster |
| nullif-column_zero-none-1024 | spark-on | 403,625.00 | 285,624.50 | -118,271.00 | 4,416.50 | faster |
| nullif-column_zero-sparse-8192 | spark-off | 147,125.00 | 81,396.00 | -65,750.00 | 3,041.75 | faster |
| nullif-column_zero-sparse-8192 | spark-on | 148,229.50 | 81,875.00 | -66,667.00 | 1,031.25 | faster |
| nullif-column_zero-half-8192 | spark-off | 147,291.50 | 81,729.50 | -65,521.00 | 1,801.75 | faster |
| nullif-column_zero-half-8192 | spark-on | 148,000.00 | 81,375.00 | -66,583.00 | 3,301.75 | faster |
| nullif-column_zero-none-262144 | spark-off | 88,958.00 | 45,167.00 | -44,062.50 | 1,135.75 | faster |
| nullif-column_zero-none-262144 | spark-on | 88,458.00 | 44,833.00 | -43,437.50 | 4,333.25 | faster |
| nullif-column_zero-half-262144 | spark-off | 89,396.00 | 46,042.00 | -43,583.00 | 1,114.25 | faster |
| nullif-column_zero-half-262144 | spark-on | 89,583.50 | 46,083.00 | -43,500.50 | 11,583.00 | faster |
| nullif-column_zero-sparse-262144 | spark-off | 90,021.00 | 46,312.50 | -43,750.50 | 1,177.00 | faster |
| nullif-column_zero-sparse-262144 | spark-on | 89,250.00 | 46,334.00 | -42,708.50 | 3,083.75 | faster |
| nullif-column_zero-none-8192 | spark-off | 143,271.00 | 78,979.00 | -64,437.50 | 2,614.75 | faster |
| nullif-column_zero-none-8192 | spark-on | 143,603.50 | 79,250.00 | -63,915.50 | 1,927.00 | faster |
| nullif-column_zero-all-262144 | spark-off | 52,458.50 | 51,979.00 | -459.00 | 229.50 | faster |
| nullif-column_zero-all-262144 | spark-on | 31,250.00 | 31,125.00 | -126.00 | 1,417.00 | within floor |
| nullif-column_zero-all-1024 | spark-off | 242,770.50 | 243,458.50 | 166.50 | 5,291.50 | within floor |
| nullif-column_zero-all-1024 | spark-on | 241,104.50 | 244,062.50 | 3,916.50 | 8,885.75 | within floor |
| nullif-column_zero-all-8192 | spark-off | 56,958.00 | 57,125.00 | 42.00 | 1,687.50 | within floor |
| nullif-column_zero-all-8192 | spark-on | 66,520.50 | 66,729.50 | 521.00 | 4,760.50 | within floor |
| nullif-column_nonzero-none-262144 | spark-off | 45,229.00 | 45,604.00 | 125.00 | 593.50 | within floor |
| nullif-columns-none-8192 | spark-on | 222,770.50 | 224,750.50 | 2,062.00 | 1,916.50 | build-layout shift |
| nullif-column_nonzero-sparse-1024 | spark-off | 355,583.50 | 358,208.50 | 5,562.50 | 4,500.00 | build-layout shift |

The new specialized kernel keeps two arguments and the original first-argument NULL flag. The same 1,389-instruction evaluator returns before calling the kernel for an all-NULL batch. The earlier rework skipped that exit. [Original and restored all-NULL routes](third-round-620-zero-literal-all-null-restored-all-null-route-layout.json.gz).

For the two ordinary controls, the execution timer starts after plan creation. The plan binds DOUBLE column inputs in both builds and the literal in the nonzero control is DOUBLE. The longer SparkNullIf entry has different FLOAT32 scalar branches and a changed error block for a comparison that does not return a Boolean. Those branches are outside these verified inputs. The retained 1,637 instructions match after local branches are paired to their matched destinations, the relocated six-byte function name is checked and Rust bounds-panic locations are identified. The rest of the DOUBLE comparison and normalization path matches. The proof follows five actual call sites to the fieldless Arrow DataType equality return paths. All linked nullable-batch eligibility implementations match.

The projection, stream, column, literal and physical scalar dispatch layouts match. The comparison verifies all 13 ProjectionExec records and the drop methods, size, alignment and two execution slots for every linked SparkNullIf record. The extra copy has the same live slots. These checks cover both the nonzero literal that delegates to native and the two DOUBLE columns that normalize then compare. [Linked instruction comparison](third-round-620-zero-literal-all-null-double-control-layout.json.gz) [Typed equality and dispatch-state checks](third-round-620-zero-literal-all-null-double-control-state.json.gz).

14 of the 18 target configurations still have a positive paired gap above their native-reference floor in this session. The native comparison table retains every before and after value and floor. [Native gaps](third-round-620-zero-literal-all-null-comparisons.json).

[Protocol](../third_round_168/nullif_trials/zero-literal-all-null.md), [binding](../third_round_168/nullif_trials/zero-literal-all-null.json), [all cells](third-round-620-zero-literal-all-null-cells.csv), [executed proof](third-round-620-zero-literal-all-null-proof.json), [differential](third-round-620-zero-literal-all-null-differential.json), [power receipt](third-round-620-zero-literal-all-null-receipt.json), [compressed raw samples](third-round-620-zero-literal-all-null-samples.jsonl.gz).
