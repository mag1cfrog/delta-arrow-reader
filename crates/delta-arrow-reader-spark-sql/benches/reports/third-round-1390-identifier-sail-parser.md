# Identifier projection via the separate Sail parser compilation

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB, native macOS 26.7.3 (25G342).

## Apple Silicon, native macOS

The products are 3f52ee48f1e7e0c60708d4aeed2854de430edb4a and 79f32e5e36d54aaf1164aa7a7469f2cecd19643d. Both focused parser differentials, 678 plan traces and all 120 executed result and scan configurations passed. Nine complete blocks retained 632,448 observations. No power transition occurred. Times are ns per statement.

| Statement | Mode | Metric | Before | After | Paired change | Floor | Raw decision |
| --- | --- | --- | ---: | ---: | ---: | ---: | --- |
| paired/projection | spark-off | logical_ns | 63,187.50 | 49,063.00 | -14,853.50 | 12,020.75 | faster |
| paired/projection | spark-on | logical_ns | 63,458.00 | 50,833.00 | -15,562.00 | 12,354.25 | faster |
| paired/delta_projection | native-plain | logical_ns | 41,583.00 | 42,125.00 | 542.00 | 437.00 | slower |
| paired/delta_projection | native-plain | physical_ns | 110,521.00 | 112,709.00 | 2,229.50 | 1,979.25 | slower |
| stress/case_200 | spark-off | logical_ns | 2,231,083.50 | 2,248,333.00 | 14,374.50 | 14,354.00 | slower |
| stress/case_200 | spark-off | physical_ns | 4,765,771.00 | 4,847,312.50 | 78,499.50 | 28,750.00 | slower |
| stress/case_200 | spark-off | total_ns | 6,998,812.50 | 7,093,500.00 | 84,979.00 | 44,531.50 | slower |
| stress/case_200 | spark-on | physical_ns | 4,773,875.00 | 4,841,750.00 | 61,645.50 | 51,333.50 | slower |
| stress/case_200 | spark-on | total_ns | 7,002,937.50 | 7,085,958.00 | 85,208.00 | 68,718.75 | slower |
| stress/in_1000 | spark-on | logical_ns | 561,312.00 | 566,312.50 | 5,500.00 | 4,760.50 | slower |

Both targets passed. The ordinary scoped parser matches at 915 normalized instructions. The separated call restores the physical scan-rename argument register sequences that differed in the last version. It retains differences at some linked calls, entries and optimizer instances. The two Delta native flags also lack a complete instruction match. The timing gate therefore remains open for the listed controls.

The five versions measured against the subquery-presence product exercise the original probe, a separate branch at statement dispatch, a Spark call-site wrapper, a separate parser module and compilation outside the Spark crate. The gain remains on the restricted grammar. The remaining control losses have not been shown to arise from the same instructions. The candidate is pending rework in draft PR #1846. It has not passed the merge or hold decision.

[Protocol](../third_round_168/trials/identifier-sail-parser.md), [cells](third-round-1390-identifier-sail-parser-cells.csv), [proof](third-round-1390-identifier-sail-parser-proof.json), [power receipt](third-round-1390-identifier-sail-parser-receipt.json), [scoped parser comparison](third-round-1390-identifier-sail-parser-scoped-layout.json.gz), [physical compiler comparison](third-round-1390-identifier-sail-parser-physical-control-layout.json.gz), [native controls](third-round-1390-identifier-sail-parser-native-layout.json.gz).

Compressed samples by block: [1](third-round-1390-identifier-sail-parser-block-01.jsonl.gz), [2](third-round-1390-identifier-sail-parser-block-02.jsonl.gz), [3](third-round-1390-identifier-sail-parser-block-03.jsonl.gz), [4](third-round-1390-identifier-sail-parser-block-04.jsonl.gz), [5](third-round-1390-identifier-sail-parser-block-05.jsonl.gz), [6](third-round-1390-identifier-sail-parser-block-06.jsonl.gz), [7](third-round-1390-identifier-sail-parser-block-07.jsonl.gz), [8](third-round-1390-identifier-sail-parser-block-08.jsonl.gz), [9](third-round-1390-identifier-sail-parser-block-09.jsonl.gz).
