# Third-round planning comparison for 400-column physical projection expressions

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB, native macOS 26.7.3 (25G342).

Compare the current staging product release 64cbdc550d53c73ac3600d0b8b7cabda580efd3e with the candidate 0fe31e6aeee3715183eeeb5f42a072cc69791b77. The candidate contains these changes.

- Build physical columns by their verified scan ordinals at `0fe31e6aeee3715183eeeb5f42a072cc69791b77`, [planning attribution and raw samples](https://github.com/mag1cfrog/delta-arrow-reader/pull/1842).

The third-round starting attribution records a paired projection-expression construction cost of 667,656.25 ns with ANSI off (floor 28,208.5 ns) and 664,135.75 ns with ANSI on (floor 29,083.75 ns). The default initial planner sees one node, no expressions and 400 fields on native, and two nodes, 800 expressions and 400 fields on Spark. A qualified Alias(Column) otherwise repeats column name resolution in the default planner. For a verified root of ordered aliases over an unfiltered scan, the existing Spark extension planner builds the same physical Column expressions by ordinal with the same output names. It hands the same ProjectionExec to the default physical optimizer. Other plans retain the existing path.

Require the focused differentials for the component patches, all 678 matching plan traces and 120 complete executed result checks, including types, field names, nullability and metadata. Record and exclude a statement from timing if its rows or executed types disagree with the committed references.

## Apple Silicon, native macOS

Use the [registered paired procedure](subquery-presence.md), including the fixed floor-study counts, A/A arms, host checks, retained observations and nine blocks. Keep any partial archive separate and restart at block 1 after a host violation. Archive the report and all raw samples in the same pull request.

The target phases are stress/wide_400 physical_ns. Each target must be faster beyond its paired floor in at least one ANSI mode and slower in neither. All other phases and the derived ordinary logical median are controls. A control slower beyond the floor must match normalized instructions and state for its actual executed path to qualify as a build-layout shift. Apply the rework rule in #1807 when a target gain occurs with a changed slower path.

Require complete exact physical plan traces, Arrow schemas and rows in both ANSI modes and both native controls. The native controls must pass under the linked instruction and state-layout rule, as must the other controls under the registered target comparison. This comparison is against the staging product containing the earlier wide alias coercion rework.
