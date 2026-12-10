# Planning comparison for case-preparation-fold-guard

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB, native macOS 26.7.3 (25G342).

The candidate source is edf8b5d8ea9a982701e26f9fb4b18245950f3d66. Both release builds passed the 678 trace comparisons and all 120 complete executed result checks. The component differentials passed. The CASE physical target is within its A/A floor in both ANSI modes. The skipped folding walks did not give a measurable target improvement. The median same-session native-configured gap moves from 598,917 to 640,250 ns with ANSI off and from 601,750 to 647,145.5 ns with ANSI on. The combined A/A floors are 230,874.5 and 116,687 ns. Both gaps remain open. None of the native controls are slower beyond their floors.

## Apple Silicon, native macOS

The session completed all 9 blocks with 632,448 observations from 4,608 processes. The power receipt records both endpoints and no changes. Costs are ns per statement.

| Statement | Mode | Metric | Before | After | Paired change | A/A floor | Decision |
| --- | --- | --- | ---: | ---: | ---: | ---: | ---: | --- |
| stress/case_200 | spark-off | physical_ns | 4,805,687.50 | 4,828,833.00 | 19,833.50 | 187,677.00 | within floor |
| stress/case_200 | spark-on | physical_ns | 4,818,146.00 | 4,838,750.00 | 38,999.50 | 73,489.50 | within floor |
| stress/in_1000 | spark-off | logical_ns | 563,687.50 | 586,000.00 | 22,542.00 | 6,656.25 | slower |
| stress/in_1000 | spark-on | logical_ns | 563,396.00 | 586,250.00 | 23,438.00 | 4,791.75 | slower |

stress/in_1000 / spark-off / logical_ns, stress/in_1000 / spark-on / logical_ns. The IN-list query reaches the ordinary Spark projection resolver before physical analysis. The linked query projection changes a tag comparison and branch, and the named-expression resolver changes from 17,172 to 17,167 instructions, including stack register accesses. Both provider and planner state layouts match. The logical paths do not qualify for a build-layout waiver. [Executable comparison](third-round-1390-case-preparation-fold-guard-in-list-control-layout.json.gz).

The paired target rule does not pass. Retain perf/1390-third-round-case-preparation-fold-guard at edf8b5d8ea9a982701e26f9fb4b18245950f3d66. The performance difference remains open.

[Protocol](../third_round_168/trials/case-preparation-fold-guard.md), [binding](../third_round_168/trials/case-preparation-fold-guard.json), [cells](third-round-1390-case-preparation-fold-guard-cells.csv), [correctness proof](third-round-1390-case-preparation-fold-guard-proof.json), [differential](third-round-1390-case-preparation-fold-guard-differential.json), [power receipt](third-round-1390-case-preparation-fold-guard-receipt.json).

The compressed samples are in [block 1](third-round-1390-case-preparation-fold-guard-block-01.jsonl.gz), [block 2](third-round-1390-case-preparation-fold-guard-block-02.jsonl.gz), [block 3](third-round-1390-case-preparation-fold-guard-block-03.jsonl.gz), [block 4](third-round-1390-case-preparation-fold-guard-block-04.jsonl.gz), [block 5](third-round-1390-case-preparation-fold-guard-block-05.jsonl.gz), [block 6](third-round-1390-case-preparation-fold-guard-block-06.jsonl.gz), [block 7](third-round-1390-case-preparation-fold-guard-block-07.jsonl.gz), [block 8](third-round-1390-case-preparation-fold-guard-block-08.jsonl.gz), [block 9](third-round-1390-case-preparation-fold-guard-block-09.jsonl.gz).
