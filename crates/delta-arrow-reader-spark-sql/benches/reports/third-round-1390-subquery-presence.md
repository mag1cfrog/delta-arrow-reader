# Subquery-presence candidate on the third-round planning schedule

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB, native macOS 26.7.3 (25G342).

The reapplied source commit is 3f52ee48f1e7e0c60708d4aeed2854de430edb4a. Its Rust files match the held commit 8940412f0d7cf7a078d5f4f18c5a0e9fcd4c56b2. UPSTREAM.md retains the intervening history and adds the archived provenance entry.

The source review checked that the borrowed traversal visits subquery expressions and scan filters and sends unsupported nodes and traversal errors to the existing lowering sequence. The original plan is returned only when the entire traversal admits it. The focused Sail test passed, and 678 trace comparisons and all 120 executed result and scan configurations per build matched.

## Apple Silicon, native macOS

Nine blocks produced 632,448 observations in 4,608 completed processes. Both endpoints recorded mains power, High Power mode and an open lid. The monitor recorded no transition. The compared results below are ns per statement.

| Statement | Mode | Phase | Before | After | Paired change | A/A floor | Decision |
| --- | --- | --- | ---: | ---: | ---: | ---: | --- |
| stress/in_1000 | spark-off | physical_ns | 3,427,208.50 | 3,185,500.00 | -245,000.00 | 44,114.50 | faster |
| stress/in_1000 | spark-on | physical_ns | 3,427,749.50 | 3,187,917.00 | -250,374.50 | 115,510.25 | faster |
| paired/ordered_limit | native-configured | logical_ns | 44,374.50 | 47,708.00 | 3,605.00 | 3,177.25 | build-layout shift |

Only the native-configured logical ORDER BY/LIMIT control crossed a slowdown floor. Its native timer ends before the Spark correlated-subquery analyzer runs. The six linked paths for benchmark dispatch, native parsing and logical lowering have the same 4,994 normalized instructions, stack operations and state accesses in both executables. Its logical plan also matched. The host rule treats the +3,605 ns reading as a build-layout shift. Both target modes passed. [Executable comparison](third-round-1390-subquery-presence-ordered-limit-layout.json.gz).

[Protocol](../third_round_168/trials/subquery-presence.md), [binding](../third_round_168/trials/subquery-presence.json), [cell table](third-round-1390-subquery-presence-cells.csv), [differential](third-round-1390-subquery-presence-differential.json), [trace and executed rows](third-round-1390-subquery-presence-proof.json), [power receipt](third-round-1390-subquery-presence-receipt.json).

Compressed samples by block: [1](third-round-1390-subquery-presence-block-01.jsonl.gz), [2](third-round-1390-subquery-presence-block-02.jsonl.gz), [3](third-round-1390-subquery-presence-block-03.jsonl.gz), [4](third-round-1390-subquery-presence-block-04.jsonl.gz), [5](third-round-1390-subquery-presence-block-05.jsonl.gz), [6](third-round-1390-subquery-presence-block-06.jsonl.gz), [7](third-round-1390-subquery-presence-block-07.jsonl.gz), [8](third-round-1390-subquery-presence-block-08.jsonl.gz), [9](third-round-1390-subquery-presence-block-09.jsonl.gz).
