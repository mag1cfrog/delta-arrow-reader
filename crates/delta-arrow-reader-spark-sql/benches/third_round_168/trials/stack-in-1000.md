# Third-round planning stack for IN-1000

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB, native macOS 26.7.3 (25G342).

Compare the fixed starting release af818a8681e3d3561a3b502351160c00824c5529 with the isolated stack dc23beddfece0a826ec42163b6bee5696b9156ea. The stack contains these changes.

- Subquery-presence check at `3f52ee48f1e7e0c60708d4aeed2854de430edb4a`, [standalone report](https://github.com/mag1cfrog/delta-arrow-reader/pull/1843).
- Literal IN-list metadata at `53c3791c2c794857f99a92fde305b42c099f5f84`, [standalone report](https://github.com/mag1cfrog/delta-arrow-reader/pull/1844).

Both changes aim at physical planning for the same IN-1000 statement. The first change is already on staging. The literal-list change stayed within both standalone A/A floors.

Require the focused differentials for the component patches, all 678 matching plan traces and 120 complete executed result checks, including types, field names, nullability and metadata. Record and exclude a statement from timing if its rows or executed types disagree with the committed references.

## Apple Silicon, native macOS

Use the [registered paired procedure](subquery-presence.md), including the fixed floor-study counts, A/A arms, host checks, retained observations and nine blocks. Keep any partial archive separate and restart at block 1 after a host violation. Archive the report and all raw samples in the same pull request.

The target phases are stress/in_1000 physical_ns. Each target must be faster beyond its paired floor in at least one ANSI mode and slower in neither. All other phases and the derived ordinary logical median are controls. A control slower beyond the floor must match normalized instructions and state for its actual executed path to qualify as a build-layout shift. Apply the rework rule in #1807 when a target gain occurs with a changed slower path.

A passing stack is followed by a paired run against the staging product, which already includes the subquery-presence change. The literal-list patch must pass that incremental comparison before its own pull request can merge. Confirm any merged combination against the original starting release.
