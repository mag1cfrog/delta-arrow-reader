# Third-round planning comparison for 400-column scan rename simplification

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB, native macOS 26.7.3 (25G342).

Compare the current staging product release 0fe31e6aeee3715183eeeb5f42a072cc69791b77 with the candidate bb91d4a1cd7142e22b24655a535ed5f7786f0521. The candidate contains these changes.

- Skip expression simplification for a proven scan rename at `bb91d4a1cd7142e22b24655a535ed5f7786f0521`, [planning attribution and raw samples](https://github.com/mag1cfrog/delta-arrow-reader/pull/1842).

The third-round starting attribution measures the simplify_expressions body at an extra paired 364,407 ns for wide_400 with ANSI off (floor 27,469 ns) and 356,937.75 ns with ANSI on (floor 38,823.5 ns). The rule receives the same two plan nodes and 400 output fields, with 800 Spark expression nodes against 400 native expression nodes. A verified ordered projection of qualified scan column aliases has no constant or algebraic expression to simplify. The candidate returns the same projection after the existing bottom-up optimizer has visited the scan. Other expressions use the existing simplifier.

Require the focused differentials for the component patches, all 678 matching plan traces and 120 complete executed result checks, including types, field names, nullability and metadata. Record and exclude a statement from timing if its rows or executed types disagree with the committed references.

## Apple Silicon, native macOS

Use the [registered paired procedure](subquery-presence.md), including the fixed floor-study counts, A/A arms, host checks, retained observations and nine blocks. Keep any partial archive separate and restart at block 1 after a host violation. Archive the report and all raw samples in the same pull request.

The target phases are stress/wide_400 physical_ns. Each target must be faster beyond its paired floor in at least one ANSI mode and slower in neither. All other phases and the derived ordinary logical median are controls. A control slower beyond the floor must match normalized instructions and state for its actual executed path to qualify as a build-layout shift. Apply the rework rule in #1807 when a target gain occurs with a changed slower path.

The focused differential compares every qualified alias with the ordinary narrow simplification path and checks computed expression fallback. Require exact native results and executed schemas and no native slowdown after applying the registered instruction and state-layout rule. Apply the registered Spark target and control gates to the current staging pair.
