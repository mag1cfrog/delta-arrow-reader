# Locating the FIND_IN_SET shift at #1568

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB, native macOS 26.7.3 (25G342).

The two releases differ in one Spark product file, the DataFusion projection optimizer. All five function families and all 12 planning configurations passed typed preflight. The 27 timing configurations completed nine blocks. The 972 processes supplied 5,508 samples. Recalculating the paired medians and floors from the process records reproduced all 51 decisions. [Protocol](../macos_closing/isolate-1568.md), [preflight](closing-168-macos-isolate-1568-proof.json.gz), [audit](closing-168-macos-isolate-1568-audit.json).

**Apple Silicon, native macOS**

| Cell | Paired change | A/A floor | Unit |
| --- | ---: | ---: | --- |
| FIND_IN_SET, native | +6.058 | 3.136 | ns/input row |
| FIND_IN_SET, Spark ANSI off | +5.358 | 3.066 | ns/input row |
| FIND_IN_SET, Spark ANSI on | +6.333 | 3.497 | ns/input row |
| IN-1000 physical planning, Spark ANSI off | -37,792 | 524,208.5 | ns/statement |
| IN-1000 physical planning, Spark ANSI on | -136,958 | 402,916.5 | ns/statement |
| 400-column physical planning, Spark ANSI off | -1,302,209 | 396,437.5 | ns/statement |
| 400-column physical planning, Spark ANSI on | -1,165,374 | 406,854 | ns/statement |

FIND_IN_SET was the only function slower in this pair. The change to the optimizer runs before the execution clock starts. Native FIND_IN_SET had also been slower in the full closing sweep. Its two Spark modes first crossed their floors in the four-source comparison. The linked execution path determines the control judgment for these observations. Both IN-1000 physical phases stayed within their floors. The intended 400-column physical and total planning measurements improved in both Spark modes.

[All 51 comparisons](closing-168-macos-isolate-1568-cells.csv), [block medians](closing-168-macos-isolate-1568-comparisons.json.gz), [raw samples](closing-168-macos-isolate-1568-samples.jsonl.gz).
