# Third-round planning comparison for 400-column alias coercion at analyzer entry

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB, native macOS 26.7.3 (25G342).

Compare the current staging product release b9bd6ef26d0614c7b7645b139248a9a06333a011 with the candidate 64cbdc550d53c73ac3600d0b8b7cabda580efd3e. The candidate contains these changes.

- Move the ordered rename check to the analyzer entry at `64cbdc550d53c73ac3600d0b8b7cabda580efd3e`, [first comparison and CASE control evidence](https://github.com/mag1cfrog/delta-arrow-reader/pull/1863).

The first comparison reduced the paired wide physical time by 1,306,375 ns with ANSI off and 1,351,271 ns with ANSI on. It also slowed the CASE physical control by 51,229.5 and 53,103.5 ns against floors of 22,176.75 and 36,697.75 ns. Its plan and projection guard increased the shared analyze_internal body from 502 to 537 linked instructions. This variant leaves the per-node routine in place and checks at the analyzer entry for a wide root projection of ordered aliases over an unfiltered scan. The existing analyzer validates the scan. The candidate rebuilds the alias schema from its qualified source fields and delegates output coercion as before. The focused test also compares the filtered scan path with the existing analyzer.

Require the focused differentials for the component patches, all 678 matching plan traces and 120 complete executed result checks, including types, field names, nullability and metadata. Record and exclude a statement from timing if its rows or executed types disagree with the committed references.

## Apple Silicon, native macOS

Use the [registered paired procedure](subquery-presence.md), including the fixed floor-study counts, A/A arms, host checks, retained observations and nine blocks. Keep any partial archive separate and restart at block 1 after a host violation. Archive the report and all raw samples in the same pull request.

The target phases are stress/wide_400 physical_ns. Each target must be faster beyond its paired floor in at least one ANSI mode and slower in neither. All other phases and the derived ordinary logical median are controls. A control slower beyond the floor must match normalized instructions and state for its actual executed path to qualify as a build-layout shift. Apply the rework rule in #1807 when a target gain occurs with a changed slower path.

Before timing, inspect the linked fallback of the shared analyzer against the baseline. Require exact native rows and executed types in both builds and no native slowdown after applying the instruction and state-layout rule. The rework may merge only if the current-staging paired target and control gates pass. The first comparison and its samples remain in #1863.
