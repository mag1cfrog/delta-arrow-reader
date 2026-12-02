# Group B planning attribution on the Mac

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB, native macOS 26.7.3 (25G342).

The session used staging `9d101a55b1ba`. The canonical and observed releases agreed on 678 plan traces. The typed preflight checked all 32 combinations of statement, configuration and release against the prior closing receipt.

## Apple Silicon, native macOS

Nine blocks retained 5,184 plans from 576 processes. The Mac stayed on mains power with its lid open. The table reports nanoseconds per statement for the ordinary release. Each gap is paired within blocks. Its floor includes the Spark and native A/A floors.

| Statement | Mode | Phase | Spark | Native | Paired gap | Floor | Decision |
| --- | --- | --- | ---: | ---: | ---: | ---: | --- |
| paired/intersect | spark-off | total | 1,099,500 | 644,271 | +388,750 | 743,354 | within floor |
| stress/in_1000 | spark-off | physical | 4,132,708 | 3,770,083 | +370,730 | 736,125 | within floor |
| stress/in_1000 | spark-on | physical | 4,176,979 | 3,770,083 | +410,438 | 710,062 | within floor |
| paired/grouped_aggregates | spark-on | total | 1,165,270 | 809,876 | +406,750 | 770,187 | within floor |
| paired/intersect | spark-off | physical | 717,792 | 516,292 | +148,271 | 501,541 | within floor |
| paired/projection | spark-on | logical | 124,478 | 86,250 | +37,626 | 47,376 | within floor |

## Native reference and source attribution

The precommitted attribution rule sums the Spark and native A/A floors. All six wall-clock differences fall inside that combined floor. The native A/A floor used to build the closing inventory is also reported, in the same row order, 280,834, 281,166, 281,166, 414,000, 197,104 and 31,875 ns. INTERSECT total, IN-1000 physical in both modes and projection logical exceed the native floor. The grouped aggregate total and INTERSECT physical remain unresolved on this Mac. None of these observations changes the inventory.

The IN-1000 analyzer spent 229,729 ns in the Spark correlated-subquery rule with ANSI on (21,708 ns floor). The rule also consumed 39,480 ns for grouped aggregates and 15,666 ns for INTERSECT. The source performs separate plan and expression traversals for projected EXISTS, outer bindings, aggregate lifting and scalar lowering. None of the three statements contains a subquery. Try a single borrowed inspection that can return the original plan when these rewrites have no input. Keep the current sequence for queries with subqueries or shapes for which the absence proof does not hold. Compare all 30 planning statements, including EXISTS and correlated scalars, before deciding the change.

For IN-1000, physical metadata alignment added 87,750 / 87,626 ns (4,792 / 7,146 ns floors). With ANSI on the alias walk and schema recomputation each took 30,500 ns. The walk descends through the literal list looking for alias metadata. If the physical gap remains after the analyzer change, test skipping that descent for a list with a bare column and literal members. Keep schema recomputation and general expressions on their existing paths. This differs from the first round's wide projection schema trials.

INTERSECT resolution added 192,979 ns over native (114,792 ns floor). It includes both input queries, their cast projections, set coercion and lowering. The existing set-resolution change from #1539 is already on staging. The measured resolver span does not separate these operations. It cannot support another resolver edit on its own.

For the bare projection, constructing the diagnostic-free Spark statement grammar took 36,458 ns (14,104 ns floor). General grammar execution took another 13,438 ns (5,625 ns floor). The first round already tried selecting the general Query factory by the first token and held it after INTERSECT slowed. Here the input is a plain list of unquoted identifiers from one table. Test whether the existing identifier and punctuation grammar can handle that bounded shape without constructing the general graph, with exact AST and source spans checked against the original parser and the original full parser for every miss. INTERSECT and grouped aggregates are controls for rejected shapes.

The observed spans include instrumentation and nested work. The routine table retains the components below the reported floors as well as those above them. Product comparisons use the ordinary release and their own preregistered floors.

[Protocol](../second_round_168/1390-group-b.md), [complete results and plan receipts](second-round-1390-group-b-proof.json.gz), [release and power receipts](second-round-1390-group-b-session.json.gz), [raw samples](second-round-1390-group-b-samples.jsonl.gz), [elapsed phase times](second-round-1390-group-b-wall.csv), [grouped spans](second-round-1390-group-b-phases.csv), [individual routine spans](second-round-1390-group-b-routines.csv).
