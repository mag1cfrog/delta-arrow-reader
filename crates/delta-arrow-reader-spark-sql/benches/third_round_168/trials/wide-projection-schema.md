# Third-round planning comparison for 400-column projection schema

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB, native macOS 26.7.3 (25G342).

Compare the current staging product release 3f52ee48f1e7e0c60708d4aeed2854de430edb4a with the candidate b9bd6ef26d0614c7b7645b139248a9a06333a011. The candidate contains these changes.

- Ordered scan rename schema construction at `b9bd6ef26d0614c7b7645b139248a9a06333a011`, [planning attribution](https://github.com/mag1cfrog/delta-arrow-reader/pull/1842).

The current attribution measured a 2,209,020.25 ns paired extra cost in OptimizeProjections for the 400-column Spark statement with ANSI off. The rule receives 800 expression nodes on Spark and 400 on native with the same two plan nodes and 400 output fields. This candidate targets the projection schema reconstruction after scan pruning by using verified scan ordinals for full ordered aliases. The existing output schema builder handles other inputs.

Require the focused differentials for the component patches, all 678 matching plan traces and 120 complete executed result checks, including types, field names, nullability and metadata. Record and exclude a statement from timing if its rows or executed types disagree with the committed references.

## Apple Silicon, native macOS

Use the [registered paired procedure](subquery-presence.md), including the fixed floor-study counts, A/A arms, host checks, retained observations and nine blocks. Keep any partial archive separate and restart at block 1 after a host violation. Archive the report and all raw samples in the same pull request.

The target phases are stress/wide_400 physical_ns. Each target must be faster beyond its paired floor in at least one ANSI mode and slower in neither. All other phases and the derived ordinary logical median are controls. A control slower beyond the floor must match normalized instructions and state for its actual executed path to qualify as a build-layout shift. Apply the rework rule in #1807 when a target gain occurs with a changed slower path.

For this DataFusion fork change, require exact native rows and executed types in the proof and no native slowdown after the instruction and state-layout rule. The reviewed product patch may merge only if this current-staging pair passes. Retain the branch with the report if it misses.
