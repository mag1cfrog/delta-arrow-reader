# Third-round planning comparison for wide integer CASE type coercion

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB, native macOS 26.7.3 (25G342).

Compare the current staging product release 0fe31e6aeee3715183eeeb5f42a072cc69791b77 with the candidate e572b28e50cc4210aac866dcea969e2b2daa22b8. The candidate contains these changes.

- Preserve an already coerced wide integer CASE at `e572b28e50cc4210aac866dcea969e2b2daa22b8`, [planning attribution and raw samples](https://github.com/mag1cfrog/delta-arrow-reader/pull/1842).

The third-round starting attribution names type_coercion as a paired extra cost of 484,708.5 ns for CASE with ANSI off (floor 13,312 ns) and 484,646.25 ns with ANSI on (floor 10,823 ns). The committed CASE's Spark input has 200 equality comparisons of one Int32 column with Int32 literals, Int32 result literals and a Boolean true base marked as Spark searched CASE. The existing traversal still coerces every child. For this guarded shape, Boolean conditions and Int32 results already have their common types, so the candidate skips the repeated CASE type checks. Every other CASE reaches the existing implementation.

Require the focused differentials for the component patches, all 678 matching plan traces and 120 complete executed result checks, including types, field names, nullability and metadata. Record and exclude a statement from timing if its rows or executed types disagree with the committed references.

## Apple Silicon, native macOS

Use the [registered paired procedure](subquery-presence.md), including the fixed floor-study counts, A/A arms, host checks, retained observations and nine blocks. Keep any partial archive separate and restart at block 1 after a host violation. Archive the report and all raw samples in the same pull request.

The target phases are stress/case_200 physical_ns. Each target must be faster beyond its paired floor in at least one ANSI mode and slower in neither. All other phases and the derived ordinary logical median are controls. A control slower beyond the floor must match normalized instructions and state for its actual executed path to qualify as a build-layout shift. Apply the rework rule in #1807 when a target gain occurs with a changed slower path.

Require native executed rows and complete schemas to match and native performance to pass the registered control rule. The focused comparison checks each wide arm against the ordinary narrow CASE coercion path, including a mixed-width fallback. Both ANSI modes and both native controls must pass the full pinned proof.
