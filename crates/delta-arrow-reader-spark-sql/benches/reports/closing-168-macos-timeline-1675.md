# Where the closing measurements first change

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB, native macOS 26.7.3 (25G342).

Four releases ran in one nine-block session. All 37 configurations passed the typed preflight. The archive contains 3,330 processes and 15,390 observations. Recalculating the 225 comparisons from the raw samples reproduced all five sets of decisions. The Mac stayed on mains power throughout. [Protocol](../macos_closing/timeline-1675.md), [samples](closing-168-macos-timeline-1675-samples.jsonl.gz), [audit](closing-168-macos-timeline-1675-audit.json).

**Apple Silicon, native macOS**

| Source interval | Faster | Within floor | Slower |
| --- | ---: | ---: | ---: |
| Original baseline to #1620 | 5 | 37 | 3 |
| #1620 to the parent of #1675 | 0 | 43 | 2 |
| Parent of #1675 to final | 2 | 38 | 5 |
| Original baseline to the parent of #1675 | 4 | 36 | 5 |
| Original baseline to final | 4 | 34 | 7 |

Between the parent of #1675 and final, the only product change in the measured Spark executables was #1675. WIDTH_BUCKET improved by 0.887 and 0.895 ns/input row in Spark ANSI off and on. The same pair reproduced five closing slowdowns. MAKE_INTERVAL took 1.294 and 1.089 ns/input row longer in ANSI off and on, against floors of 0.740 and 0.677. TRY_MAKE_INTERVAL took 0.824 ns/input row longer in ANSI on against 0.617. LEVENSHTEIN took 4.092 and 3.765 ns/input row longer against 2.591 and 1.244. These functions use different adapters from WIDTH_BUCKET. The linked instructions and state of their execution paths determine how to judge those five controls.

FROM_UNIXTIME first crossed its floor between #1620 and the parent of #1675, by 11.718 and 9.951 ns/input row in ANSI off and on. Native FIND_IN_SET was already 4.952 ns/input row slower at #1620, against a floor of 3.136. The [separate comparison of #1620 itself](closing-168-macos-isolate-1620.md) found no slowdown. Both intervals contain multiple product changes.

Both Spark configurations of FIND_IN_SET also crossed the floor in this session. Their original closing measurements fell within the floor. All three configurations are retained in the data. The [17 original flags](closing-168-macos-timeline-1675-closing-flags.csv) are listed with their closing measurements and each of the five new comparisons. A result within the floor of this session leaves an earlier closing flag open until its cause is established.

[All 225 comparisons](closing-168-macos-timeline-1675-cells.csv), [per-block medians](closing-168-macos-timeline-1675-comparisons.json.gz), [typed results at #1620](closing-168-macos-timeline-1675-proof-middle.json.gz), [typed results at the parent of #1675](closing-168-macos-timeline-1675-proof-parent.json.gz), [typed results at final](closing-168-macos-timeline-1675-proof-final.json.gz).
