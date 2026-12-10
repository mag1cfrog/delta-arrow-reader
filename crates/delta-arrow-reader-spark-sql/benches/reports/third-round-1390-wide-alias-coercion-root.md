# Planning comparison for wide-alias-coercion-root

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB, native macOS 26.7.3 (25G342).

The candidate source is 64cbdc550d53c73ac3600d0b8b7cabda580efd3e. Both release builds passed the 678 trace comparisons and all 120 complete executed result checks. The component differentials passed. The 400-column physical phase improves beyond the A/A floor in both ANSI modes. All 182 native comparisons are within their floors, and no Spark control is slower beyond its floor. The CASE physical paired changes are -24,437 ns with ANSI off and +10,646.5 ns with ANSI on. This session's CASE physical floors are 382,885.5 and 397,135.5 ns, wider than in the first session. Its CASE total changes are -28,125 and +26,499.5 ns against floors of 552,406.25 and 578,656.25 ns.

The shared analyzer matches all 502 normalized instructions, including stack and state accesses. The analyzer entry changes from 391 to 110 instructions. [Executable preflight](third-round-1390-wide-alias-coercion-root-shared-analyzer-preflight.json)

The same-session physical gap to native-configured falls from 4,002,791.5 to 2,634,708.5 ns with ANSI off and from 4,037,542 to 2,575,832.5 ns with ANSI on. Both gaps remain above the respective combined A/A floors of 709,135 and 706,666.75 ns.

## Apple Silicon, native macOS

The session completed all 9 blocks with 632,448 observations from 4,608 processes. The power receipt records both endpoints and no changes. Costs are ns per statement.

| Statement | Mode | Metric | Before | After | Paired change | A/A floor | Decision |
| --- | --- | --- | ---: | ---: | ---: | ---: | ---: | --- |
| stress/wide_400 | spark-off | physical_ns | 6,985,916.50 | 5,665,104.00 | -1,376,166.50 | 589,551.75 | faster |
| stress/wide_400 | spark-on | physical_ns | 6,984,000.00 | 5,619,145.50 | -1,377,083.50 | 587,083.50 | faster |

The comparison passes on the current staging product. The reviewed candidate is eligible for its product pull request.

[Protocol](../third_round_168/trials/wide-alias-coercion-root.md), [binding](../third_round_168/trials/wide-alias-coercion-root.json), [cells](third-round-1390-wide-alias-coercion-root-cells.csv), [correctness proof](third-round-1390-wide-alias-coercion-root-proof.json), [differential](third-round-1390-wide-alias-coercion-root-differential.json), [power receipt](third-round-1390-wide-alias-coercion-root-receipt.json).

The compressed samples are in [block 1](third-round-1390-wide-alias-coercion-root-block-01.jsonl.gz), [block 2](third-round-1390-wide-alias-coercion-root-block-02.jsonl.gz), [block 3](third-round-1390-wide-alias-coercion-root-block-03.jsonl.gz), [block 4](third-round-1390-wide-alias-coercion-root-block-04.jsonl.gz), [block 5](third-round-1390-wide-alias-coercion-root-block-05.jsonl.gz), [block 6](third-round-1390-wide-alias-coercion-root-block-06.jsonl.gz), [block 7](third-round-1390-wide-alias-coercion-root-block-07.jsonl.gz), [block 8](third-round-1390-wide-alias-coercion-root-block-08.jsonl.gz), [block 9](third-round-1390-wide-alias-coercion-root-block-09.jsonl.gz).
