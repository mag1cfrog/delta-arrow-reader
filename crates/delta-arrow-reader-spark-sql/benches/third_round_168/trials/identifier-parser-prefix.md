# Third-round planning comparison for prefix-bounded bare identifier parser

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB, native macOS 26.7.3 (25G342).

Compare the current staging product release bb91d4a1cd7142e22b24655a535ed5f7786f0521 with the candidate 813c30eedf33d428ee834ecc7ba8ffd4b2a15a0a. The candidate contains these changes.

- Bound the identifier check at the Sail single-statement parser at `813c30eedf33d428ee834ecc7ba8ffd4b2a15a0a`, [earlier paired runs and control evidence](https://github.com/mag1cfrog/delta-arrow-reader/pull/1846).

The latest #1846 trial reduced the paired bare-projection logical time by 14,853.5 ns with ANSI off and 15,562 ns with ANSI on, but CASE, IN-list and Delta controls were slower beyond their A/A floors with linked instruction differences. The previous probe scans the end of long non-projection statements. Rework rejects CASE at the first expression or a WHERE clause after the table name. The original lexer check still validates admitted SQL. The guard sits inside the existing Sail single-statement parser entry, with the general parser remaining its fallback. The Spark frontend call stays the same.

Require the focused differentials for the component patches, all 678 matching plan traces and 120 complete executed result checks, including types, field names, nullability and metadata. Record and exclude a statement from timing if its rows or executed types disagree with the committed references.

## Apple Silicon, native macOS

Use the [registered paired procedure](subquery-presence.md), including the fixed floor-study counts, A/A arms, host checks, retained observations and nine blocks. Keep any partial archive separate and restart at block 1 after a host violation. Archive the report and all raw samples in the same pull request.

The target phases are paired/projection logical_ns. Each target must be faster beyond its paired floor in at least one ANSI mode and slower in neither. All other phases and the derived ordinary logical median are controls. A control slower beyond the floor must match normalized instructions and state for its actual executed path to qualify as a build-layout shift. Apply the rework rule in #1807 when a target gain occurs with a changed slower path.

Before the run inspect the linked general parser, Spark frontend and previously slower CASE, IN-list and Delta paths using the registered Mach-O normalizer. Retain branch, stack and state operands. Record any changed or unavailable routines and require an actual instruction and state match before waiving a timing gate. Require all pinned traces and complete execution results to match. Preserve the six complete #1846 sessions and its separate interrupted archive.
