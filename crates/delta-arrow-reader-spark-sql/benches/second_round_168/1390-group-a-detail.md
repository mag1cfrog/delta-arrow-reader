# Locate the remaining planning work inside resolved stages

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB. Apple Silicon, native macOS 26.7.3 (25G342).

The [first session](1390-group-a.md) measured the 148 group A targets. The [detail schedule](1390-group-a-detail.json) selects 29 actual statements. A target must have both a repeated canonical gap and a resolved enclosing resolution, preparation, analyzer, logical optimizer or projection-rule cost in the appropriate phase. The two ordinary median rows use all 25 paired statements when selected.

Use the same canonical release at `3b871a14012f7ad01e9356191f86806f1e0190ff` and a separate observed release built with Rust 1.96.0 from that source. The [detail observer](group_a_detail.py) adds batch-level timers in the disposable checkout. First match the 678 canonical traces. Compare all rows, executed schemas, Arrow types and Delta scan reads in both builds and all four modes with the closing references. Exclude and report a statement with any mismatch.

## Apple Silicon, native macOS

Keep the Mac on mains power in High Power mode with the lid open and no competing build or benchmark. Prevent sleep. The main and worker threads use user-interactive QoS. macOS chooses the cores. Omit Linux pinning, RSS and address-space limits. Record power and lid at both ends and monitor transitions. An interrupted run goes in its own archive before a restart at block one.

Run nine blocks, two warmups and nine retained plans per process. In each of the four configurations take canonical A, observed A, canonical B and observed B in turn. Reverse cell and arm order in even blocks. With all selected statements admitted, the schedule has 4,176 processes and 37,584 retained plans. Allow five minutes per process and six hours for the session.

During Spark expression preparation, separately time the owned expression vectors created to count column uses and their enclosing traversal. During resolution, time formatting the CASE display name, materializing columns in the hidden-field check, and the four projection rewrite passes after wildcard expansion. Separate projections containing only bare columns from other expressions. Count actual hidden-field removals. During scan-rename planning, time the ordinal loop. After a successful loop of at least 64 fields, replay the two renamed-field comparisons once per ordinal and separately replay the field lookups without comparisons. The replay has a different caller. Include an empty interval at each of these sites.

Use the same ordinary contrasts and A/A floors as the first session. For each observed event, sum its calls within a sample, then take the process median. For the field comparison replay subtract its matched field-lookup replay within the same sample. Take the within-block midpoint of the two arm medians and contrast Spark with native. For a new cause, require a repeated ordinary target, a positive work estimate above its own combined A/A floor and the matching empty-clock estimate, and a reachable source operation that preserves results when removed. The native driver supplies a zero observation for a Spark-only site it never enters. Keep call counts and nested intervals separate. Apply the at-most-three limit per function before registering any product trial.
