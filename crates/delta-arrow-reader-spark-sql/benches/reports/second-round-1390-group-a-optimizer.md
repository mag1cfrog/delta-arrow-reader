# Copy costs inside logical and physical projection optimizers

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB. Apple Silicon, native macOS 26.7.3 (25G342).

At staging `3b871a14012f7ad01e9356191f86806f1e0190ff`, both releases agreed on 152 full row, schema, Arrow type and Delta scan checks. All 678 plan traces agreed. The session retained 24,624 plans from 2,736 processes.

## Apple Silicon, native macOS

For each observation site, the table shows the largest measured excess among real statements in the selected schedule. Times are ns per statement. They are inclusive within the site. The [full table](second-round-1390-group-a-optimizer-events.csv) gives both ANSI modes for every site that ran and the corresponding number of calls. The native-configured arm supplies the reference.

| Observation site | Statement | ANSI | Spark | Native | Excess | A/A floor | Empty timer | Spark calls |
| --- | --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| distribution.empty_mapping | stress/wide_400 | off | 7,417 | 0 | 7,417 | 375 | 20 | 1 |
| selection.identity_clone | stress/wide_400 | off | 33,813 | 7,500 | 26,313 | 772 | 42 | 2 |
| selection.other_clone | stress/cte_eight | on | 1,603 | 0 | 1,603 | 333 | 209 | 8 |

The upper observation at a site need not coincide with its enclosing phase maximum. The [ordinary gaps](second-round-1390-group-a-optimizer-gaps.csv) give the same-session planning comparison. A work estimate must exceed both its floor and its empty timer before it can support a cause. The original phase totals and all 148 target rows are in the [first session](second-round-1390-group-a.md).

The Mac stayed on mains power with its lid open from 2026-12-04T04:00:45.264408+00:00 to 2026-12-04T04:18:00.812720+00:00. [Protocol](../second_round_168/1390-group-a-optimizer.md). [Full result checks](second-round-1390-group-a-optimizer-proof.json.gz), [Power and release receipts](second-round-1390-group-a-optimizer-session.json.gz), [Raw samples](second-round-1390-group-a-optimizer-samples.jsonl.gz).
