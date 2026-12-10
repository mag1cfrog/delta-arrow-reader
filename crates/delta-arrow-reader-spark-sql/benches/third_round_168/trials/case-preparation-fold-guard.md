# Third-round planning comparison for CASE analyzer clock and RAND folding guard

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB, native macOS 26.7.3 (25G342).

Compare the current staging product release 0fe31e6aeee3715183eeeb5f42a072cc69791b77 with the candidate edf8b5d8ea9a982701e26f9fb4b18245950f3d66. The candidate contains these changes.

- Borrowed guard for the clock and RAND folding walks at `edf8b5d8ea9a982701e26f9fb4b18245950f3d66`, [planning attribution and raw samples](https://github.com/mag1cfrog/delta-arrow-reader/pull/1842).

The third-round starting attribution named preserve_spark_expression_errors. Its paired extra cost for the 200-branch CASE is 601,301.75 ns with ANSI off (floor 18,010.25 ns) and 602,551.75 ns with ANSI on (floor 18,447.75 ns). The Spark analyzer receives 813 expression nodes across three plan nodes, compared with 804 expression nodes across two plan nodes on native. The candidate checks borrowed expressions for a bound query clock or a range comparison before the two existing owned folding walks. The 200 equality comparisons need neither fold. The original folding path handles mixed expressions, and all later preparation continues unchanged.

Require the focused differentials for the component patches, all 678 matching plan traces and 120 complete executed result checks, including types, field names, nullability and metadata. Record and exclude a statement from timing if its rows or executed types disagree with the committed references.

## Apple Silicon, native macOS

Use the [registered paired procedure](subquery-presence.md), including the fixed floor-study counts, A/A arms, host checks, retained observations and nine blocks. Keep any partial archive separate and restart at block 1 after a host violation. Archive the report and all raw samples in the same pull request.

The target phases are stress/case_200 physical_ns. Each target must be faster beyond its paired floor in at least one ANSI mode and slower in neither. All other phases and the derived ordinary logical median are controls. A control slower beyond the floor must match normalized instructions and state for its actual executed path to qualify as a build-layout shift. Apply the rework rule in #1807 when a target gain occurs with a changed slower path.

Run the existing RAND guard and query clock differentials before the paired run. Require all 678 pinned plan traces and 120 complete execution results and schemas to match. Apply the registered Spark target and native and Spark control rules to the current staging pair.
