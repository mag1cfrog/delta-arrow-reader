# Third-round planning comparison for empty filter mapping on wide projections

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB, native macOS 26.7.3 (25G342).

Compare the current staging product release 813c30eedf33d428ee834ecc7ba8ffd4b2a15a0a with the candidate 0f38a54eaf42440c79ee2fb639a1a7f2721fa9a2. The candidate contains these changes.

- Return the empty child filter description before projection alias remapping at `0f38a54eaf42440c79ee2fb639a1a7f2721fa9a2`, [wide projection phase accounting](https://github.com/mag1cfrog/delta-arrow-reader/pull/1842).

In the starting attribution the wide projection adds 211,698 and 213,729.25 ns with ANSI off in the pre- and post-optimization filter pushdown rule bodies. With ANSI on the additions are 211,760.25 and 211,812.5 ns. Native-configured has a single scan. Spark adds a 400-column projection. Its gather_filters_for_pushdown constructs a reverse alias map and schema remapper on both visits although there are no parent predicates. The projector constructs each field under its alias, so an empty predicate list needs only the existing empty child filter descriptor. Keep the rest of the rule, including recursion into the scan, and use the previous mapping when a predicate is present.

Require the focused differentials for the component patches, all 678 matching plan traces and 120 complete executed result checks, including types, field names, nullability and metadata. Record and exclude a statement from timing if its rows or executed types disagree with the committed references.

## Apple Silicon, native macOS

Use the [registered paired procedure](subquery-presence.md), including the fixed floor-study counts, A/A arms, host checks, retained observations and nine blocks. Keep any partial archive separate and restart at block 1 after a host violation. Archive the report and all raw samples in the same pull request.

The target phases are stress/wide_400 physical_ns. Each target must be faster beyond its paired floor in at least one ANSI mode and slower in neither. All other phases and the derived ordinary logical median are controls. A control slower beyond the floor must match normalized instructions and state for its actual executed path to qualify as a build-layout shift. Apply the rework rule in #1807 when a target gain occurs with a changed slower path.

This changes the existing DataFusion physical-plan fork. Require matching native and Spark results and no actual native timing regression. If a native control crosses the floor, compare the linked routine and state it executes before deciding the gate.
