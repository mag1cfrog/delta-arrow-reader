# Planning comparison for wide-scan-alias-simplification

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB, native macOS 26.7.3 (25G342).

The candidate source is bb91d4a1cd7142e22b24655a535ed5f7786f0521. Both release builds passed the 678 trace comparisons and all 120 complete executed result checks. The component differentials passed. The wide Spark projection passes the physical target in both ANSI modes. All 182 native comparisons are within their A/A floors. No Spark control is slower beyond its floor. The wide total cells are faster by 373,812.5 and 451,646 ns, compared with floors of 285,687.75 and 297,625 ns. The median same-session physical gap to native-configured falls from 2,072,521.5 to 1,676,854 ns with ANSI off and from 2,217,354.5 to 1,748,979 ns with ANSI on. These gaps remain open above the combined A/A floors of 327,510.5 and 321,364.75 ns.

## Apple Silicon, native macOS

The session completed all 9 blocks with 632,448 observations from 4,608 processes. The power receipt records both endpoints and no changes. Costs are ns per statement.

| Statement | Mode | Metric | Before | After | Paired change | A/A floor | Decision |
| --- | --- | --- | ---: | ---: | ---: | ---: | ---: | --- |
| stress/wide_400 | spark-off | physical_ns | 5,095,458.50 | 4,716,813.00 | -375,583.50 | 204,000.00 | faster |
| stress/wide_400 | spark-on | physical_ns | 5,268,604.00 | 4,835,729.00 | -401,437.50 | 197,854.25 | faster |

The comparison passes on the current staging product. The reviewed candidate is eligible for its product pull request.

[Protocol](../third_round_168/trials/wide-scan-alias-simplification.md), [binding](../third_round_168/trials/wide-scan-alias-simplification.json), [cells](third-round-1390-wide-scan-alias-simplification-cells.csv), [correctness proof](third-round-1390-wide-scan-alias-simplification-proof.json), [differential](third-round-1390-wide-scan-alias-simplification-differential.json), [power receipt](third-round-1390-wide-scan-alias-simplification-receipt.json).

The compressed samples are in [block 1](third-round-1390-wide-scan-alias-simplification-block-01.jsonl.gz), [block 2](third-round-1390-wide-scan-alias-simplification-block-02.jsonl.gz), [block 3](third-round-1390-wide-scan-alias-simplification-block-03.jsonl.gz), [block 4](third-round-1390-wide-scan-alias-simplification-block-04.jsonl.gz), [block 5](third-round-1390-wide-scan-alias-simplification-block-05.jsonl.gz), [block 6](third-round-1390-wide-scan-alias-simplification-block-06.jsonl.gz), [block 7](third-round-1390-wide-scan-alias-simplification-block-07.jsonl.gz), [block 8](third-round-1390-wide-scan-alias-simplification-block-08.jsonl.gz), [block 9](third-round-1390-wide-scan-alias-simplification-block-09.jsonl.gz).
