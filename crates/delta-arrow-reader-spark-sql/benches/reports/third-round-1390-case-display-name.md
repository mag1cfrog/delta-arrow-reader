# Standalone planning comparison for case-display-name

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB, native macOS 26.7.3 (25G342).

The archived product is 92ee8fb8ec58aca1ad18e1676f55429d8eef98bf. The isolated reapplied product is e407dedcc3dd8dd566c5255895dffb740437c54f. Both release builds passed the 678 trace comparisons and all 120 complete executed result checks. The candidate's focused differential also passed. CASE 200 logical planning improved in ANSI off by a paired 15,209 ns against a 14,521 ns floor. The ANSI-on logical change was within its floor. Both total-planning cells also stayed within their floors, so the candidate misses its two-phase target rule.

## Apple Silicon, native macOS

The session completed all 9 blocks with 632,448 observations from 4,608 processes. The power receipt records both endpoints and no changes. Costs are ns per statement.

| Statement | Mode | Metric | Before | After | Paired change | A/A floor | Decision |
| --- | --- | --- | ---: | ---: | ---: | ---: | ---: | --- |
| stress/wide_400 | native-configured | physical_ns | 2,999,625.50 | 3,069,312.00 | 68,895.50 | 37,031.00 | build-layout shift |
| stress/wide_400 | native-configured | total_ns | 4,824,687.50 | 4,893,541.50 | 81,228.00 | 55,020.75 | build-layout shift |
| stress/wide_400 | native-plain | physical_ns | 2,855,854.50 | 2,935,937.50 | 74,230.00 | 41,854.25 | build-layout shift |
| stress/case_200 | spark-off | logical_ns | 2,239,895.50 | 2,228,666.50 | -15,209.00 | 14,521.00 | faster |
| stress/case_200 | spark-off | total_ns | 7,236,770.50 | 7,234,396.00 | -20,604.00 | 33,062.50 | within floor |
| stress/case_200 | spark-on | logical_ns | 2,243,750.00 | 2,228,166.50 | -17,229.00 | 65,739.50 | within floor |
| stress/case_200 | spark-on | total_ns | 7,241,625.50 | 7,220,374.50 | -14,167.00 | 192,458.75 | within floor |

stress/wide_400 / native-configured / physical_ns, stress/wide_400 / native-configured / total_ns, stress/wide_400 / native-plain / physical_ns. The executable comparison matched 62 distinct linked routine pairs at 42,649 normalized instructions, including the native parser, analyzer, optimizer and physical planner that produce the identical wide scan. Stack and state field accesses matched. Linked scan, projection, planner and analyzer state records also matched. The three native timing shifts are build-layout shifts. [Executable comparison](third-round-1390-case-display-name-control-layout.json.gz).

The paired target rule does not pass. Retain perf/1390-third-round-case-display-name at e407dedcc3dd8dd566c5255895dffb740437c54f for the stack comparisons. The performance difference remains open.

[Protocol](../third_round_168/trials/case-display-name.md), [binding](../third_round_168/trials/case-display-name.json), [cells](third-round-1390-case-display-name-cells.csv), [correctness proof](third-round-1390-case-display-name-proof.json), [differential](third-round-1390-case-display-name-differential.json), [power receipt](third-round-1390-case-display-name-receipt.json).

Compressed samples by block: [1](third-round-1390-case-display-name-block-01.jsonl.gz), [2](third-round-1390-case-display-name-block-02.jsonl.gz), [3](third-round-1390-case-display-name-block-03.jsonl.gz), [4](third-round-1390-case-display-name-block-04.jsonl.gz), [5](third-round-1390-case-display-name-block-05.jsonl.gz), [6](third-round-1390-case-display-name-block-06.jsonl.gz), [7](third-round-1390-case-display-name-block-07.jsonl.gz), [8](third-round-1390-case-display-name-block-08.jsonl.gz), [9](third-round-1390-case-display-name-block-09.jsonl.gz).
