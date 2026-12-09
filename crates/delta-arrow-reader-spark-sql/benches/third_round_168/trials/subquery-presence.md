# Recheck the held subquery-presence change for #1390

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB, native macOS 26.7.3 (25G342).

The held commit is 8940412f0d7cf7a078d5f4f18c5a0e9fcd4c56b2 from perf/1390-subquery-presence. The new binding pins the reapplied commit and the original staging release. The borrowed traversal admits only projection, filter, aggregate, subquery alias and table scan nodes. An expression subquery contributes its own logical Subquery node and sends the plan through the existing lowering rule. Require the focused differential checks, 678 matching trace and exact Arrow schema comparisons, and matching executed output in all 120 configurations per build. Report any mismatched statement and omit it from timing.

## Apple Silicon, native macOS

Run release builds on this Mac. Use mains power with the lid open and High Power mode active. Apply the #1560 checks for user-interactive thread QoS, competing builds and benchmarks, caffeinate and the start, end and continuous power record. Omit Linux-specific controls.

Run all 30 statements and four modes in the same session. Within each block use the before, after and two staging A/A arms. Use the union of the counts selected by the planning floor table for each statement, including the fixed count for all 25 members of the ordinary logical median. Alternate arm, count and cell order by block. The process limit is 300 seconds and the session limit is 72 hours. Archive each block. If the host conditions change, preserve the partial attempt and restart at block 1.

The target is physical planning of stress/in_1000, in both ANSI modes. Compare the median of the nine within-block differences of process medians using each cell's chosen count. The floor is the greatest of the absolute A/A arm median separation and either half-range. The target must be faster beyond the floor in at least one ANSI mode and slower in neither. Check the other modes and all other phases against their own floors. When a control outside the intended path is slower, inspect normalized instructions and routine state layouts as specified by #1560. Apply the #1807 rework rule if a target is faster and an actual control is slower. Record raw samples for every run and hold the exact source when the decision requires it.
