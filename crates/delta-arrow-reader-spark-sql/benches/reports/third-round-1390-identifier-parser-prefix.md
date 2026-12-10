# Planning comparison for identifier-parser-prefix

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB, native macOS 26.7.3 (25G342).

The candidate source is 813c30eedf33d428ee834ecc7ba8ffd4b2a15a0a. Both release builds passed the 678 trace comparisons and all 120 complete executed result checks. The component differentials passed. The bare projection logical phase improves beyond the A/A floor in both ANSI modes. The entry probe now lives inside Sail's single-statement parser. Its preflight matched 42 of 44 routine pairs, with the entry and general fallback different as expected. The native follow-up located and matched the two state layouts that the first selector did not find. The CASE, IN-list and Delta controls from #1846 are within their floors. The median same-session logical gap to native-configured goes from 18,146 to 6,499.5 ns with ANSI off (combined floor 3,614.75 ns) and from 18,291.5 to 6,438 ns with ANSI on (combined floor 2,635.5 ns). Both gaps remain open. The six completed runs and the interrupted archive in #1846 are retained.

## Apple Silicon, native macOS

The session completed all 9 blocks with 632,448 observations from 4,608 processes. The power receipt records both endpoints and no changes. Costs are ns per statement.

| Statement | Mode | Metric | Before | After | Paired change | A/A floor | Decision |
| --- | --- | --- | ---: | ---: | ---: | ---: | ---: | --- |
| paired/projection | spark-off | logical_ns | 45,250.00 | 35,042.00 | -10,708.50 | 2,875.00 | faster |
| paired/projection | native-configured | logical_ns | 26,666.50 | 28,375.50 | 1,625.00 | 739.75 | build-layout shift |
| paired/projection | native-configured | physical_ns | 33,833.00 | 35,542.00 | 1,562.50 | 1,073.00 | build-layout shift |
| paired/projection | native-configured | total_ns | 60,791.00 | 64,333.50 | 3,791.50 | 2,218.75 | build-layout shift |
| paired/projection | spark-on | logical_ns | 45,291.00 | 34,333.50 | -11,083.00 | 1,895.75 | faster |

paired/projection / native-configured / logical_ns, paired/projection / native-configured / physical_ns, paired/projection / native-configured / total_ns. The native timer calls DataFusion SQL and the configured physical planner. Both releases give the same logical projection and single scan. All 38 linked routine pairs have the same 21,994 normalized instructions, including parser, binder, optimizer, analyzer, planner and scan. Five linked planner, analyzer and scan state layouts match. The three shifts count as build layout. [Executable comparison](third-round-1390-identifier-parser-prefix-native-projection-layout.json.gz).

The comparison passes on the current staging product. The reviewed candidate is eligible for its product pull request.

[Protocol](../third_round_168/trials/identifier-parser-prefix.md), [binding](../third_round_168/trials/identifier-parser-prefix.json), [cells](third-round-1390-identifier-parser-prefix-cells.csv), [correctness proof](third-round-1390-identifier-parser-prefix-proof.json), [differential](third-round-1390-identifier-parser-prefix-differential.json), [power receipt](third-round-1390-identifier-parser-prefix-receipt.json).

The compressed samples are in [block 1](third-round-1390-identifier-parser-prefix-block-01.jsonl.gz), [block 2](third-round-1390-identifier-parser-prefix-block-02.jsonl.gz), [block 3](third-round-1390-identifier-parser-prefix-block-03.jsonl.gz), [block 4](third-round-1390-identifier-parser-prefix-block-04.jsonl.gz), [block 5](third-round-1390-identifier-parser-prefix-block-05.jsonl.gz), [block 6](third-round-1390-identifier-parser-prefix-block-06.jsonl.gz), [block 7](third-round-1390-identifier-parser-prefix-block-07.jsonl.gz), [block 8](third-round-1390-identifier-parser-prefix-block-08.jsonl.gz), [block 9](third-round-1390-identifier-parser-prefix-block-09.jsonl.gz).
