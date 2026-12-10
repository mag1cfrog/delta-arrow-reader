# Incremental planning comparison for CASE 200 against current staging

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB, native macOS 26.7.3 (25G342).

Compare the current staging product release 3f52ee48f1e7e0c60708d4aeed2854de430edb4a with the candidate d6b14b66a787fd37ec77953d964f5c3b8593dae3. The candidate contains these changes.

- Borrowed CASE consumer walk at `2622ab52665f2732b416a51c5b488a6e139b509f`, [standalone report](https://github.com/mag1cfrog/delta-arrow-reader/pull/1849).
- CASE display names at `e407dedcc3dd8dd566c5255895dffb740437c54f`, [standalone report](https://github.com/mag1cfrog/delta-arrow-reader/pull/1850).
- Lazy visible-column projection at `2b389130e7ca225e4c7a037f161d80d141b068b0`, [standalone report](https://github.com/mag1cfrog/delta-arrow-reader/pull/1852).

The CASE 200 stack passed the original starting-release comparison with ANSI off. This comparison applies all three changes to the current staging head. The baseline release is source-identical to the staging product outside the benchmark report files.

Require the focused differentials for the component patches, all 678 matching plan traces and 120 complete executed result checks, including types, field names, nullability and metadata. Record and exclude a statement from timing if its rows or executed types disagree with the committed references.

## Apple Silicon, native macOS

Use the [registered paired procedure](subquery-presence.md), including the fixed floor-study counts, A/A arms, host checks, retained observations and nine blocks. Keep any partial archive separate and restart at block 1 after a host violation. Archive the report and all raw samples in the same pull request.

The target phases are stress/case_200 total_ns. Each target must be faster beyond its paired floor in at least one ANSI mode and slower in neither. All other phases and the derived ordinary logical median are controls. A control slower beyond the floor must match normalized instructions and state for its actual executed path to qualify as a build-layout shift. Apply the rework rule in #1807 when a target gain occurs with a changed slower path.

If this comparison passes, merge the three reviewed component changes in stack order in separate pull requests. Confirm the final merged product against the staging product that preceded the component merges in one paired session. Leave a stack that misses the target rule on its registered branch.
