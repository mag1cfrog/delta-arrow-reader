# Third-round planning stack for CASE 200

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB, native macOS 26.7.3 (25G342).

Compare the fixed starting product release af818a8681e3d3561a3b502351160c00824c5529 with the candidate c61ce6a1adcea87eac6f37c662c963a2d8db6f0c. The candidate contains these changes.

- Borrowed CASE consumer walk at `2622ab52665f2732b416a51c5b488a6e139b509f`, [standalone report](https://github.com/mag1cfrog/delta-arrow-reader/pull/1849).
- CASE display names at `e407dedcc3dd8dd566c5255895dffb740437c54f`, [standalone report](https://github.com/mag1cfrog/delta-arrow-reader/pull/1850).
- Lazy visible-column projection at `2b389130e7ca225e4c7a037f161d80d141b068b0`, [standalone report](https://github.com/mag1cfrog/delta-arrow-reader/pull/1852).

These changes all target total planning for the CASE 200 statement, where each standalone result was within both floors.

Require the focused differentials for the component patches, all 678 matching plan traces and 120 complete executed result checks, including types, field names, nullability and metadata. Record and exclude a statement from timing if its rows or executed types disagree with the committed references.

## Apple Silicon, native macOS

Use the [registered paired procedure](subquery-presence.md), including the fixed floor-study counts, A/A arms, host checks, retained observations and nine blocks. Keep any partial archive separate and restart at block 1 after a host violation. Archive the report and all raw samples in the same pull request.

The target phases are stress/case_200 total_ns. Each target must be faster beyond its paired floor in at least one ANSI mode and slower in neither. All other phases and the derived ordinary logical median are controls. A control slower beyond the floor must match normalized instructions and state for its actual executed path to qualify as a build-layout shift. Apply the rework rule in #1807 when a target gain occurs with a changed slower path.

If the stack passes, confirm the stack against the current staging product before merging. Merge the participating changes as separate pull requests in stack order, then confirm the final merged product against the base in one paired comparison.
