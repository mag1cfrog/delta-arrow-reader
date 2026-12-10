# Incremental planning comparison for incremental IN-1000 metadata

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB, native macOS 26.7.3 (25G342).

Compare the current staging product release 3f52ee48f1e7e0c60708d4aeed2854de430edb4a with the candidate 4c59df375648cc495523121c4f0e9d50812f6acd. The candidate contains these changes.

- Literal IN-list metadata at `53c3791c2c794857f99a92fde305b42c099f5f84`, [standalone report](https://github.com/mag1cfrog/delta-arrow-reader/pull/1844).

The first stack cleared the original round baseline in both ANSI modes. This comparison applies only the literal-list metadata change to the current product, which already includes the subquery-presence change. The baseline release is source-identical to the staging product, outside the benchmark report files.

Require the focused differentials for the component patches, all 678 matching plan traces and 120 complete executed result checks, including types, field names, nullability and metadata. Record and exclude a statement from timing if its rows or executed types disagree with the committed references.

## Apple Silicon, native macOS

Use the [registered paired procedure](subquery-presence.md), including the fixed floor-study counts, A/A arms, host checks, retained observations and nine blocks. Keep any partial archive separate and restart at block 1 after a host violation. Archive the report and all raw samples in the same pull request.

The target phases are stress/in_1000 physical_ns. Each target must be faster beyond its paired floor in at least one ANSI mode and slower in neither. All other phases and the derived ordinary logical median are controls. A control slower beyond the floor must match normalized instructions and state for its actual executed path to qualify as a build-layout shift. Apply the rework rule in #1807 when a target gain occurs with a changed slower path.

A qualifying incremental comparison permits a reviewed product pull request containing the literal-list change. After that merge, confirm the combined product against the original round baseline in one session. Leave a change that misses its target rule on the registered source branch.
