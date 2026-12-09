# Standalone planning comparison for borrow-rename-fields

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB, native macOS 26.7.3 (25G342).

The archived product is 14185d73f66745b2d5b9577716a216174e98ffbb. The isolated reapplied product is 3da30fa9c47ffbae1606a2926282d73d90f71324. Both release builds passed the 678 trace comparisons and all 120 complete executed result checks. The candidate's focused differential also passed. The focused test compares all 64 pairs of Arrow fields against the original equality. Neither target improves. The ANSI-on wide projection total slows beyond its floor. The changed scan-rename routine has 381 before and 346 after instructions.

## Apple Silicon, native macOS

The session completed all 9 blocks with 632,448 observations from 4,608 processes. The power receipt records both endpoints and no changes. Costs are ns per statement.

| Statement | Mode | Metric | Before | After | Paired change | A/A floor | Decision |
| --- | --- | --- | ---: | ---: | ---: | ---: | ---: | --- |
| paired/cte_chain | native-configured | logical_ns | 108,208.50 | 111,395.50 | 3,563.00 | 2,958.00 | build-layout shift |
| stress/wide_400 | spark-off | logical_ns | 2,083,458.50 | 2,136,312.00 | 52,354.00 | 28,218.75 | build-layout shift |
| stress/wide_400 | spark-off | physical_ns | 9,763,667.00 | 9,901,354.50 | 129,646.00 | 198,906.00 | within floor |
| stress/wide_400 | spark-off | total_ns | 11,850,812.00 | 12,036,916.50 | 179,896.50 | 241,291.75 | within floor |
| stress/wide_400 | native-configured | total_ns | 4,803,812.50 | 4,909,333.50 | 97,314.50 | 76,708.00 | build-layout shift |
| stress/wide_400 | spark-on | logical_ns | 2,090,625.50 | 2,143,249.50 | 53,166.50 | 8,499.75 | build-layout shift |
| stress/wide_400 | spark-on | physical_ns | 9,720,958.50 | 9,841,500.00 | 128,625.00 | 131,646.00 | within floor |
| stress/wide_400 | spark-on | total_ns | 11,826,771.00 | 11,981,749.50 | 181,312.50 | 132,572.75 | slower |
| stress/wide_400 | native-plain | logical_ns | 1,816,749.50 | 1,860,833.50 | 44,813.00 | 23,979.25 | build-layout shift |
| stress/wide_400 | native-plain | physical_ns | 2,850,791.50 | 2,895,875.00 | 53,228.50 | 41,625.00 | build-layout shift |
| stress/wide_400 | native-plain | total_ns | 4,661,624.50 | 4,747,813.00 | 97,166.50 | 77,146.25 | build-layout shift |

paired/cte_chain / native-configured / logical_ns. The named logical and native routines match at 32,571 normalized instructions across 51 bodies, including stack and state accesses. The linked scan, projection and window state records match. The changed scan-rename code runs only in the Spark physical path. Its change is assessed on the target, while this control is a build-layout shift. [Executable comparison](third-round-1390-borrow-rename-fields-control-layout.json.gz).

stress/wide_400 / spark-off / logical_ns. The named logical and native routines match at 32,571 normalized instructions across 51 bodies, including stack and state accesses. The linked scan, projection and window state records match. The changed scan-rename code runs only in the Spark physical path. Its change is assessed on the target, while this control is a build-layout shift. [Executable comparison](third-round-1390-borrow-rename-fields-control-layout.json.gz).

stress/wide_400 / native-configured / total_ns. The named logical and native routines match at 32,571 normalized instructions across 51 bodies, including stack and state accesses. The linked scan, projection and window state records match. The changed scan-rename code runs only in the Spark physical path. Its change is assessed on the target, while this control is a build-layout shift. [Executable comparison](third-round-1390-borrow-rename-fields-control-layout.json.gz).

stress/wide_400 / spark-on / logical_ns. The named logical and native routines match at 32,571 normalized instructions across 51 bodies, including stack and state accesses. The linked scan, projection and window state records match. The changed scan-rename code runs only in the Spark physical path. Its change is assessed on the target, while this control is a build-layout shift. [Executable comparison](third-round-1390-borrow-rename-fields-control-layout.json.gz).

stress/wide_400 / native-plain / logical_ns. The named logical and native routines match at 32,571 normalized instructions across 51 bodies, including stack and state accesses. The linked scan, projection and window state records match. The changed scan-rename code runs only in the Spark physical path. Its change is assessed on the target, while this control is a build-layout shift. [Executable comparison](third-round-1390-borrow-rename-fields-control-layout.json.gz).

stress/wide_400 / native-plain / physical_ns. The named logical and native routines match at 32,571 normalized instructions across 51 bodies, including stack and state accesses. The linked scan, projection and window state records match. The changed scan-rename code runs only in the Spark physical path. Its change is assessed on the target, while this control is a build-layout shift. [Executable comparison](third-round-1390-borrow-rename-fields-control-layout.json.gz).

stress/wide_400 / native-plain / total_ns. The named logical and native routines match at 32,571 normalized instructions across 51 bodies, including stack and state accesses. The linked scan, projection and window state records match. The changed scan-rename code runs only in the Spark physical path. Its change is assessed on the target, while this control is a build-layout shift. [Executable comparison](third-round-1390-borrow-rename-fields-control-layout.json.gz).

The paired target rule does not pass. Retain perf/1390-third-round-borrow-rename-fields at 3da30fa9c47ffbae1606a2926282d73d90f71324 for the stack comparisons. The performance difference remains open.

[Protocol](../third_round_168/trials/borrow-rename-fields.md), [binding](../third_round_168/trials/borrow-rename-fields.json), [cells](third-round-1390-borrow-rename-fields-cells.csv), [correctness proof](third-round-1390-borrow-rename-fields-proof.json), [differential](third-round-1390-borrow-rename-fields-differential.json), [power receipt](third-round-1390-borrow-rename-fields-receipt.json).

Compressed samples by block: [1](third-round-1390-borrow-rename-fields-block-01.jsonl.gz), [2](third-round-1390-borrow-rename-fields-block-02.jsonl.gz), [3](third-round-1390-borrow-rename-fields-block-03.jsonl.gz), [4](third-round-1390-borrow-rename-fields-block-04.jsonl.gz), [5](third-round-1390-borrow-rename-fields-block-05.jsonl.gz), [6](third-round-1390-borrow-rename-fields-block-06.jsonl.gz), [7](third-round-1390-borrow-rename-fields-block-07.jsonl.gz), [8](third-round-1390-borrow-rename-fields-block-08.jsonl.gz), [9](third-round-1390-borrow-rename-fields-block-09.jsonl.gz).
