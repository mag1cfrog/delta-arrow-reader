# CASE output name construction

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB. Apple Silicon, native macOS 26.7.3 (25G342).

The CASE formatter allocates intermediate strings for WHEN, THEN and ELSE while building the resolved output name. The observed span includes copying the final text.

The formatter differential checks the original output bytes for both function spellings, empty and long argument lists, nested expressions, UTF-8 names and both distinct flags. Name resolution and result types follow their existing paths.

The staging release at `3b871a14012f7ad01e9356191f86806f1e0190ff` has identical product sources to staging `6256b95866c16d6859126915f7a5a8fcc9d91f40`. The candidate is `92ee8fb8ec58aca1ad18e1676f55429d8eef98bf`. The [manifest](1390-case-display-name.json) pins the builds, the complete result reference, the 30 existing statements and the [paired planning runner](../macos_rounds/planning.py). Require 678 matching plan traces and 240 checks of complete rows, executed schemas, Arrow types and scan reads before timing. Exclude and report a statement whose reference differs.

## Apple Silicon, native macOS

Use Rust 1.96.0 release builds, mains power and High Power mode with the lid open. Prevent sleep and verify user-interactive QoS on the main thread and every benchmark worker. macOS selects cores. Omit Linux pinning, RSS and address-space limits. Keep other builds and benchmarks idle. Check power and lid before and after the session, monitor transitions throughout, and archive interrupted samples separately before a restart at block one.

Run all 30 statements in native-plain, native-configured and both Spark ANSI modes. Run the two builds and two staging A/A arms in turn. Alternate arm and cell order by block. Nine blocks, two warmups and nine retained plans per process give 4,320 processes and 38,880 samples. Bound each process to five minutes and the session to three hours. For the derived ordinary logical median use the same 25 paired members in each arm and block.

For each phase, take the median of individual within-block differences of process medians. The A/A floor is the maximum of the difference in arm medians in absolute value and the half-range of either arm. A tie is within the floor. The targets are stress/case_200 logical_ns, stress/case_200 total_ns. Each target must improve beyond its floor in at least one ANSI mode, with no target slower in either. Check the other logical, physical and total phases as controls. Hold a candidate with an incomplete comparison, different outputs or a slower control after applying the instruction and state-layout rule. Record all raw samples regardless of the decision.
