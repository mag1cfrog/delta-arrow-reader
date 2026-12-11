# NULLIF zero-literal planning comparison

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB, native macOS 26.7.3 (25G342).

## Apple Silicon, native macOS

All nine blocks completed in one session, with 7,884 processes, 978,804 retained observations and no power transition. The focused differential passed. Both builds matched the recorded native results and formulas, and all 216 complete IPC comparisons between builds passed. The proof records the 24 changed Spark plans, including the all-NULL controls.

Both ANSI modes of all nine targets improve beyond their floors. The earlier nonzero control in spark-off stays within its floor. All 73 native configurations stay within their floors. Six all-NULL Spark controls are slower. The candidate requires a rework to retain the all-NULL fast path.

| Statement | Mode | Before | After | Paired change | A/A floor | Decision |
| --- | --- | ---: | ---: | ---: | ---: | --- |
| nullif-column_zero-sparse-1024 | spark-off | 469,958.00 | 329,791.00 | -140,417.00 | 25,749.50 | faster |
| nullif-column_zero-sparse-1024 | spark-on | 458,896.00 | 322,062.00 | -134,896.00 | 29,489.50 | faster |
| nullif-column_zero-half-1024 | spark-off | 426,604.50 | 295,458.00 | -132,979.50 | 15,396.25 | faster |
| nullif-column_zero-half-1024 | spark-on | 468,417.00 | 329,708.00 | -137,333.00 | 14,667.00 | faster |
| nullif-column_zero-none-1024 | spark-off | 434,521.00 | 309,125.00 | -124,688.00 | 26,843.75 | faster |
| nullif-column_zero-none-1024 | spark-on | 406,875.00 | 281,374.50 | -126,042.00 | 15,812.25 | faster |
| nullif-column_zero-sparse-8192 | spark-off | 149,854.00 | 83,646.00 | -66,896.00 | 11,771.00 | faster |
| nullif-column_zero-sparse-8192 | spark-on | 149,771.00 | 82,541.50 | -66,833.50 | 12,447.75 | faster |
| nullif-column_zero-half-8192 | spark-off | 149,208.50 | 82,458.50 | -67,500.50 | 13,656.25 | faster |
| nullif-column_zero-half-8192 | spark-on | 151,395.50 | 86,208.00 | -67,437.50 | 14,250.25 | faster |
| nullif-column_zero-none-262144 | spark-off | 88,874.50 | 45,417.00 | -43,562.00 | 12,198.00 | faster |
| nullif-column_zero-none-262144 | spark-on | 88,646.00 | 44,937.50 | -44,499.50 | 14,979.25 | faster |
| nullif-column_zero-half-262144 | spark-off | 90,625.00 | 46,104.00 | -44,521.50 | 5,104.25 | faster |
| nullif-column_zero-half-262144 | spark-on | 94,812.50 | 46,937.50 | -46,458.00 | 13,479.25 | faster |
| nullif-column_zero-sparse-262144 | spark-off | 96,354.50 | 46,333.50 | -49,584.00 | 9,166.50 | faster |
| nullif-column_zero-sparse-262144 | spark-on | 90,021.00 | 45,874.50 | -44,208.50 | 10,312.25 | faster |
| nullif-column_zero-none-8192 | spark-off | 147,354.00 | 80,666.50 | -65,958.50 | 5,437.50 | faster |
| nullif-column_zero-none-8192 | spark-on | 145,375.00 | 80,708.00 | -65,874.50 | 4,739.50 | faster |
| nullif-column_nonzero-none-262144 | spark-off | 45,979.50 | 45,584.00 | -437.50 | 8,666.75 | within floor |
| nullif-column_zero-all-262144 | spark-off | 40,687.50 | 47,187.50 | 11,167.00 | 10,177.00 | slower |
| nullif-column_zero-all-262144 | spark-on | 31,500.00 | 51,917.00 | 19,750.00 | 6,917.00 | slower |
| nullif-column_zero-all-1024 | spark-off | 246,417.00 | 300,020.50 | 52,271.00 | 19,416.75 | slower |
| nullif-column_zero-all-1024 | spark-on | 247,167.00 | 300,375.00 | 52,292.00 | 28,698.25 | slower |
| nullif-column_zero-all-8192 | spark-off | 57,958.00 | 89,500.00 | 29,917.00 | 6,687.50 | slower |
| nullif-column_zero-all-8192 | spark-on | 61,500.00 | 83,104.50 | 22,062.50 | 6,479.50 | slower |

The execution measurements above are ns per statement. The old plans send the all-NULL column to SparkNullIf. Its first-argument flag makes the physical evaluator return a typed all-NULL array before kernel invocation. The new plans send it to SparkNullIfZero, which has no such flag, invokes IsZeroFunc and applies the validity mask to every batch. The physical evaluator matches at 1,389 normalized instructions. The different function and its dispatch state explain why the additional work runs. The flag is a real code-path difference. [All-NULL plans and linked routines](third-round-620-zero-literal-planning-all-null-route-layout.json.gz).

The prior nonzero control has the same plan. The staging and candidate Spark batch entries have 1,672 and 1,677 instructions, and the native NULLIF kernel matches at 510. The nonzero timing stays within the floor on this pair. [Batch-entry comparison](third-round-620-zero-literal-planning-nonzero-entry-layout.json.gz).

Keep the candidate and its measurements while the specialized zero path is reworked to handle an all-NULL batch before zero detection. The ordinary NULLIF path and user-facing NULLIFZERO remain outside that change.

[Protocol](../third_round_168/nullif_trials/zero-literal-planning.md), [binding](../third_round_168/nullif_trials/zero-literal-planning.json), [all cells](third-round-620-zero-literal-planning-cells.csv), [native gaps](third-round-620-zero-literal-planning-comparisons.json), [executed proof](third-round-620-zero-literal-planning-proof.json), [differential](third-round-620-zero-literal-planning-differential.json), [power receipt](third-round-620-zero-literal-planning-receipt.json), [compressed raw samples](third-round-620-zero-literal-planning-samples.jsonl.gz).
