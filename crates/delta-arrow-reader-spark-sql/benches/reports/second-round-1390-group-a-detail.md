# Planning costs inside the Spark resolver and preparation passes

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB. Apple Silicon, native macOS 26.7.3 (25G342).

At staging `3b871a14012f7ad01e9356191f86806f1e0190ff`, both releases agreed on 232 full row, schema, Arrow type and Delta scan checks. All 678 plan traces agreed. The session retained 37,584 plans from 4,176 processes.

## Apple Silicon, native macOS

For each observation site, the table shows the largest measured excess among real statements in the selected schedule. Times are ns per statement. They are inclusive within the site. The [full table](second-round-1390-group-a-detail-events.csv) gives both ANSI modes for every site that ran and the corresponding number of calls. The native-configured arm supplies the reference.

| Observation site | Statement | ANSI | Spark | Native | Excess | A/A floor | Empty timer | Spark calls |
| --- | --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| case_columns.count | stress/wide_400 | on | 59,292 | 0 | 59,292 | 2,437 | 42 | 1 |
| case_columns.materialize | stress/wide_400 | on | 18,478 | 0 | 18,478 | 480 | 42 | 2 |
| case_name.build | stress/case_200 | on | 12,333 | 0 | 12,333 | 938 | 42 | 1 |
| hidden.check | stress/cte_eight | off | 19,458 | 0 | 19,458 | 4,064 | 727 | 25 |
| hidden.columns | stress/wide_400 | off | 4,834 | 0 | 4,834 | 146 | 20 | 1 |
| hidden.removed | paired/delta_filter | off | 42 | 0 | 42 | 21 | 42 | 1 |
| rename.compare_minus_read | stress/wide_400 | on | 35,438 | 0 | 35,438 | 230 | 20 | 1 |
| rename.fields_compare | stress/wide_400 | on | 37,021 | 0 | 37,021 | 271 | 20 | 1 |
| rename.fields_read | stress/wide_400 | off | 1,584 | 0 | 1,584 | 84 | 20 | 1 |
| rename.ordinal_loop | stress/wide_400 | on | 65,458 | 0 | 65,458 | 2,208 | 20 | 1 |
| rewriters.columns | stress/wide_400 | on | 81,292 | 0 | 81,292 | 1,563 | 20 | 1 |
| rewriters.other | stress/case_200 | on | 145,584 | 0 | 145,584 | 7,396 | 20 | 1 |

The upper observation at a site need not coincide with its enclosing phase maximum. The [ordinary gaps](second-round-1390-group-a-detail-gaps.csv) give the same-session planning comparison. A work estimate must exceed both its floor and its empty timer before it can support a cause. The original phase totals and all 148 target rows are in the [first session](second-round-1390-group-a.md).

The Mac stayed on mains power with its lid open from 2026-12-04T03:26:52.412227+00:00 to 2026-12-04T03:52:57.037665+00:00. [Protocol](../second_round_168/1390-group-a-detail.md). [Full result checks](second-round-1390-group-a-detail-proof.json.gz), [Power and release receipts](second-round-1390-group-a-detail-session.json.gz), [Raw samples](second-round-1390-group-a-detail-samples.jsonl.gz).
