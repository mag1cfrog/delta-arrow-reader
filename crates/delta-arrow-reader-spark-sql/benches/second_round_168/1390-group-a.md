# Attribute the 148 group A planning differences

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB. Apple Silicon, native macOS 26.7.3 (25G342).

The [manifest](1390-group-a.json) names 28 statements with direct inventory rows, in descending order of their largest frozen group A gap. Two inventory rows represent the ordinary logical median. Add `paired/delta_aggregate` as its 25th ordinary member. This gives 29 actual SQL statements. The 148 target rows comprise 42 logical, 52 physical and 54 total planning times. Each statement runs in native-configured, both Spark ANSI modes and native-plain. Native-configured is the reference.

Build both release drivers at staging `3b871a14012f7ad01e9356191f86806f1e0190ff` with Rust 1.96.0. The [observer and runner](planning_group_b.py) add timing hooks only to a disposable checkout. Compare all 678 observed and canonical plan traces. On each build verify the full rows, executed schema and Arrow types against the [closing reference](../reports/closing-168-macos-statement-proof.json.gz). Check native agreement and the number of Delta scan reads. The 29 statements give 232 typed checks across the two builds. Exclude an entire statement if a configuration differs and report the affected rows.

## Apple Silicon, native macOS

Use mains power, High Power mode and an open lid. Prevent sleep and verify user-interactive QoS for main and worker threads. macOS chooses the cores. Omit Linux CPU pinning, RSS and address-space limits. Run no competing build or benchmark. Record power and lid before and after timing and monitor transitions throughout. Archive an interrupted session separately before restarting at block one.

Run nine blocks with two warmups and nine retained plans per process. For each statement and configuration take canonical A, observed A, canonical B and observed B in turn. Reverse cells and arms in even blocks. All admitted statements give 4,176 processes and 37,584 retained plans. Bound each process to five minutes and the whole session to six hours. Commit every sample, both build receipts, the power record and all phase observations.

Each process contributes its median of nine retained plans. Within a block take the midpoint of a build's two arms per configuration and subtract the native-configured midpoint from Spark. Report the median of the nine block differences in ns per statement. A configuration's A/A floor is the greatest of its two arm half-ranges and the absolute separation of the two arm medians. Add the native and Spark floors for each attribution contrast. Only a positive excess strictly beyond the combined floor counts as slower. A tie is within the floor.

For the two ordinary logical median targets, take the median of the 25 ordinary statement process medians within the same mode, arm and block. Apply the same paired contrast to those block values. Compute component summaries for this derived row as in the [first-round reducer](../macos_rounds/planning_attribution_summary.py). The member statements carry the result proofs.

Use the canonical comparison to decide which inventory gaps repeat. On the observed build, report every statement's Spark and native stage and routine costs with their floors. Nested spans overlap. Inspect the corresponding phase for logical or physical targets and both phases for a total target. Before naming a candidate, match a repeated gap to work in a resolved span, check the executed source and rule out changes already tried. Record the reason for each row that has no new cause. When an inclusive span contains several possible causes, preregister a narrower measurement before attributing cost to any of them. Subsequent candidate trials use their own paired sessions and the merge rule of #1560.
