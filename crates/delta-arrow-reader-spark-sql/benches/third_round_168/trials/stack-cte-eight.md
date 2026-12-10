# Third-round planning stack for eight-CTE projection

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB, native macOS 26.7.3 (25G342).

Compare the fixed starting product release af818a8681e3d3561a3b502351160c00824c5529 with the candidate 5b60c875bb8d3fcdfa99632aaf11d043a6211c3a. The candidate contains these changes.

- Owned projection expressions at `48e67d4db408d82ff46e3dc66c644cc844b3619c`, [standalone report](https://github.com/mag1cfrog/delta-arrow-reader/pull/1848).
- Borrowed CASE consumer walk at `2622ab52665f2732b416a51c5b488a6e139b509f`, [standalone report](https://github.com/mag1cfrog/delta-arrow-reader/pull/1849).
- Empty projection requirements at `a6de94857ccd990b770a04df8aa7c64c5ac405b9`, [standalone report](https://github.com/mag1cfrog/delta-arrow-reader/pull/1853).

These changes all target physical planning for the eight-CTE projection, where each standalone result was within both floors. Delta projection and all native phases remain controls.

Require the focused differentials for the component patches, all 678 matching plan traces and 120 complete executed result checks, including types, field names, nullability and metadata. Record and exclude a statement from timing if its rows or executed types disagree with the committed references.

## Apple Silicon, native macOS

Use the [registered paired procedure](subquery-presence.md), including the fixed floor-study counts, A/A arms, host checks, retained observations and nine blocks. Keep any partial archive separate and restart at block 1 after a host violation. Archive the report and all raw samples in the same pull request.

The target phases are stress/cte_eight physical_ns. Each target must be faster beyond its paired floor in at least one ANSI mode and slower in neither. All other phases and the derived ordinary logical median are controls. A control slower beyond the floor must match normalized instructions and state for its actual executed path to qualify as a build-layout shift. Apply the rework rule in #1807 when a target gain occurs with a changed slower path.

If the stack passes, confirm the stack against the current staging product before merging. Merge the participating changes as separate pull requests in stack order, then confirm the final merged product against the base in one paired comparison.
