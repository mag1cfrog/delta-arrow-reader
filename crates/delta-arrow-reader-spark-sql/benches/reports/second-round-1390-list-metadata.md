# Literal IN-list metadata comparison

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB, native macOS 26.7.3 (25G342).

**Held.** IN-1000 physical changed by -70,583 ns with ANSI off and -21,374 ns with ANSI on. Both improvements were inside their respective 392,812 / 638,062 ns floors. The native DISTINCT control was a build-layout shift. Keep `perf/1390-literal-list-metadata` at `8c7a21a47105fc186e82498d861b3c91f0d32bec` for x86 confirmation.

At staging `9d101a55b1ba` and candidate `8c7a21a47105`, all 678 plan traces and 240 complete result and schema checks agreed with their references. The differential test passed before timing.

## Apple Silicon, native macOS

The nine-block session ran from 2026-12-02T18:19:53.531312+00:00 to 2026-12-02T18:49:26.082645+00:00 with mains power and the lid open throughout. It retained 38,880 planning measurements in 4,320 processes. The target is stress/in_1000, physical phase. Units are ns per statement.

| Configuration | Before | After | Paired change | A/A floor | Decision | Gap to native after | Native A/A floor |
| --- | ---: | ---: | ---: | ---: | --- | ---: | ---: |
| native-configured | 3,373,750 | 3,449,458 | -77,583 | 483,542 | within floor | +0 | 483,542 |
| spark-off | 3,967,542 | 4,035,333 | -70,583 | 392,812 | within floor | +646,542 | 483,542 |
| spark-on | 4,083,666 | 3,745,625 | -21,374 | 638,062 | within floor | +526,084 | 483,542 |
| native-plain | 2,937,458 | 3,277,167 | +9,917 | 500,521 | within floor | -332,624 | 483,542 |

## Review

The metadata removal function acts on aliases. Neither a column leaf nor a literal leaf can be an alias. A literal list with a computed or aliased member runs the original expression traversal. Schema recomputation and SQL NULL handling use the same code in both builds. The Rust differential compared empty, large, mixed, NULL, negated and metadata-bearing list expressions with the original walk. It also checked a non-list expression.

## Controls

Of 360 phase comparisons, 1 crossed their slowdown floor. The per-cell table includes all 30 statements and all four configurations.

| Case | Configuration | Phase | Change | Floor |
| --- | --- | --- | ---: | ---: |
| paired/distinct | native-configured | total | +105,626 | 100,167 |

[Protocol](../second_round_168/1390-list-metadata.md), [complete paired table](second-round-1390-list-metadata-comparisons.csv), [typed reference checks](second-round-1390-list-metadata-proof.json.gz), [binary and power receipts](second-round-1390-list-metadata-session.json.gz), [raw planning samples](second-round-1390-list-metadata-samples.jsonl.gz).

The native-configured DISTINCT total was +105,626 ns against a 100,167 ns floor. This statement plans an aggregate and a data source. The driver, native parser and statement lowering, the configured planner and analyzer, the two optimizer implementations referenced by SessionState, the aggregate constructor and the data-source path had 23 distinct normalized bodies with 16,405 instructions. All matched. Two routines loaded a relocated anonymous constant. The complete 20-byte read-only record was identical in both images, delimited by matching symbol extents and free of dyld rebases. Stack and field offsets matched. Linked aggregate and data-source states had matching virtual tables, sizes of 176 and 32 bytes and 8-byte alignment. The configured planner state had size 0 and alignment 1 in both. Rule 5 treats this control as a build-layout shift. [Routine, caller and state-layout comparison](second-round-1390-list-metadata-routines.json.gz)

The candidate still exceeded native by 646,542 / 526,084 ns with a native floor of 483,542 ns. Both bounded IN-1000 changes remain unmerged.
