# Planning comparison for projection-empty-filter-pushdown

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB, native macOS 26.7.3 (25G342).

The candidate source is 0f38a54eaf42440c79ee2fb639a1a7f2721fa9a2. Both release builds passed the 678 trace comparisons and all 120 complete executed result checks. The component differentials passed. Both 400-column physical targets pass. The candidate returns the existing empty child filter description without building the reverse alias map when the parent has no predicate. It retains the previous remapper for actual parent predicates. The median same-session gap to native-configured moves from 1,640,916 to 1,215,666 ns with ANSI off (combined floor 184,052 ns) and from 1,660,729.5 to 1,234,937.5 ns with ANSI on (combined floor 231,323 ns). Both stay open. The recovery commit archives the interrupted attempt separately, including two complete blocks and a partial third. Only attempt 02 is used below. [Recovery protocol and interrupted archive](third-round-1390-projection-empty-filter-pushdown-attempt-01-recovery.md).

## Apple Silicon, native macOS

The session completed all 9 blocks with 632,448 observations from 4,608 processes. The power receipt records both endpoints and no changes. Costs are ns per statement.

| Statement | Mode | Metric | Before | After | Paired change | A/A floor | Decision |
| --- | --- | --- | ---: | ---: | ---: | ---: | ---: | --- |
| stress/wide_400 | spark-off | physical_ns | 4,646,000.00 | 4,213,791.50 | -432,292.00 | 95,249.75 | faster |
| stress/wide_400 | spark-on | physical_ns | 4,648,145.50 | 4,228,791.50 | -420,229.50 | 142,520.75 | faster |
| stress/case_200 | native-configured | logical_ns | 1,098,937.50 | 1,119,687.50 | 27,104.00 | 22,031.25 | build-layout shift |

stress/case_200 / native-configured / logical_ns. The native CASE logical timer calls DataFusion SQL and ends before physical filter pushdown. The plan, 20,933 normalized instructions in 30 linked routines, and the three checked provider, scan and planner state layouts match. The above-floor timing is a build-layout shift. [Executable comparison](third-round-1390-projection-empty-filter-pushdown-case-native-logical-layout.json.gz).

The comparison passes on the current staging product. The reviewed candidate is eligible for its product pull request.

[Protocol](../third_round_168/trials/projection-empty-filter-pushdown.md), [binding](../third_round_168/trials/projection-empty-filter-pushdown.json), [cells](third-round-1390-projection-empty-filter-pushdown-cells.csv), [correctness proof](third-round-1390-projection-empty-filter-pushdown-proof.json), [differential](third-round-1390-projection-empty-filter-pushdown-differential.json), [power receipt](third-round-1390-projection-empty-filter-pushdown-receipt.json).

The compressed samples are in [block 1](third-round-1390-projection-empty-filter-pushdown-block-01.jsonl.gz), [block 2](third-round-1390-projection-empty-filter-pushdown-block-02.jsonl.gz), [block 3](third-round-1390-projection-empty-filter-pushdown-block-03.jsonl.gz), [block 4](third-round-1390-projection-empty-filter-pushdown-block-04.jsonl.gz), [block 5](third-round-1390-projection-empty-filter-pushdown-block-05.jsonl.gz), [block 6](third-round-1390-projection-empty-filter-pushdown-block-06.jsonl.gz), [block 7](third-round-1390-projection-empty-filter-pushdown-block-07.jsonl.gz), [block 8](third-round-1390-projection-empty-filter-pushdown-block-08.jsonl.gz), [block 9](third-round-1390-projection-empty-filter-pushdown-block-09.jsonl.gz).
