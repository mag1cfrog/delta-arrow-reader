# Planning comparison for wide-alias-type-coercion

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB, native macOS 26.7.3 (25G342).

The candidate source is fecd980a7e210387c68baf3cc2285af596da8ea0. Both release builds passed the 678 trace comparisons and all 120 complete executed result checks. The component differentials passed. The wide Spark projection is faster in both ANSI modes. In this session its median blockwise physical planning gap to native-configured falls from 3,955,604 to 2,652,416.5 ns with ANSI off and from 3,998,729.5 to 2,656,083 ns with ANSI on. The combined A/A floors for those reference comparisons are 126,864.75 and 286,781.25 ns. CASE remains slower in physical and total planning and reaches the changed shared analyzer. These flags require rework before a product merge.

## Apple Silicon, native macOS

The session completed all 9 blocks with 632,448 observations from 4,608 processes. The power receipt records both endpoints and no changes. Costs are ns per statement.

| Statement | Mode | Metric | Before | After | Paired change | A/A floor | Decision |
| --- | --- | --- | ---: | ---: | ---: | ---: | ---: | --- |
| stress/wide_400 | spark-off | physical_ns | 6,912,417.00 | 5,561,958.00 | -1,306,375.00 | 64,979.25 | faster |
| stress/wide_400 | spark-on | physical_ns | 6,932,125.50 | 5,578,646.00 | -1,351,271.00 | 224,895.75 | faster |
| stress/case_200 | spark-off | logical_ns | 2,233,166.50 | 2,254,291.50 | 23,833.50 | 6,770.50 | build-layout shift |
| stress/case_200 | spark-off | physical_ns | 4,800,896.00 | 4,863,187.50 | 51,229.50 | 22,176.75 | slower |
| stress/case_200 | spark-off | total_ns | 7,035,416.50 | 7,123,104.00 | 75,854.50 | 23,791.00 | slower |
| stress/case_200 | native-configured | logical_ns | 1,095,354.00 | 1,105,646.00 | 9,667.00 | 8,781.25 | build-layout shift |
| stress/case_200 | spark-on | logical_ns | 2,231,187.50 | 2,258,083.00 | 27,708.00 | 19,197.75 | build-layout shift |
| stress/case_200 | spark-on | physical_ns | 4,809,917.00 | 4,865,958.00 | 53,103.50 | 36,697.75 | slower |
| stress/case_200 | spark-on | total_ns | 7,032,833.50 | 7,121,833.00 | 81,999.50 | 54,354.50 | slower |

stress/case_200 / spark-off / logical_ns, stress/case_200 / spark-on / logical_ns. The 16 Spark logical routines match across 68,445 normalized instructions, including stack and state-field accesses. The memory provider and planner layouts also match. [Executable comparison](third-round-1390-wide-alias-type-coercion-case-control-layout.json.gz).

stress/case_200 / spark-off / physical_ns, stress/case_200 / spark-off / total_ns, stress/case_200 / spark-on / physical_ns, stress/case_200 / spark-on / total_ns. CASE enters the modified type coercion routine during physical planning. The analyzer rule vtables and their state layouts match, but analyze_internal has 537 instructions in the candidate and 502 in the baseline. The candidate tests the plan and projection shape before the existing work. The CASE projection falls back after those changed instructions. [Executable comparison](third-round-1390-wide-alias-type-coercion-case-control-layout.json.gz).

stress/case_200 / native-configured / logical_ns. The 15 native logical routines match across 14,917 normalized instructions, including stack and state-field accesses. [Executable comparison](third-round-1390-wide-alias-type-coercion-case-control-layout.json.gz).

The candidate requires further rework on its changed controls before a merge decision.

[Protocol](../third_round_168/trials/wide-alias-type-coercion.md), [binding](../third_round_168/trials/wide-alias-type-coercion.json), [cells](third-round-1390-wide-alias-type-coercion-cells.csv), [correctness proof](third-round-1390-wide-alias-type-coercion-proof.json), [differential](third-round-1390-wide-alias-type-coercion-differential.json), [power receipt](third-round-1390-wide-alias-type-coercion-receipt.json).

The compressed samples are in [block 1](third-round-1390-wide-alias-type-coercion-block-01.jsonl.gz), [block 2](third-round-1390-wide-alias-type-coercion-block-02.jsonl.gz), [block 3](third-round-1390-wide-alias-type-coercion-block-03.jsonl.gz), [block 4](third-round-1390-wide-alias-type-coercion-block-04.jsonl.gz), [block 5](third-round-1390-wide-alias-type-coercion-block-05.jsonl.gz), [block 6](third-round-1390-wide-alias-type-coercion-block-06.jsonl.gz), [block 7](third-round-1390-wide-alias-type-coercion-block-07.jsonl.gz), [block 8](third-round-1390-wide-alias-type-coercion-block-08.jsonl.gz), [block 9](third-round-1390-wide-alias-type-coercion-block-09.jsonl.gz).
