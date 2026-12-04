# Full ordered expression selection in projection pruning

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB. Apple Silicon, native macOS 26.7.3 (25G342).

The projection optimizer owns its input expression vector, but copies each selected expression even when the selection is the entire original sequence.

The source review checked identity against the complete ordered index range, including both empty and partial selections. All other indices retain the indexed copy. The focused test executes full, sparse, reversed and repeated outputs against typed input batches.

The staging release at `3b871a14012f7ad01e9356191f86806f1e0190ff` has identical product sources to staging `a087853a8028e18cf51d07a082bae0d46059e1b9`. The candidate is `c2fb4699fb1162df36a8d2104875bc6dc63ed9df`. The [manifest](1390-owned-projection-expressions.json) pins the builds, the complete result reference, the 30 existing statements and the [paired planning runner](../macos_rounds/planning.py). Require 678 matching plan traces and 240 checks of complete rows, executed schemas, Arrow types and scan reads before timing. Exclude and report a statement whose reference differs.

## Apple Silicon, native macOS

Use Rust 1.96.0 release builds, mains power and High Power mode with the lid open. Prevent sleep and verify user-interactive QoS on the main thread and every benchmark worker. macOS selects cores. Omit Linux pinning, RSS and address-space limits. Keep other builds and benchmarks idle. Check power and lid before and after the session, monitor transitions throughout, and archive interrupted samples separately before a restart at block one.

Run all 30 statements in native-plain, native-configured and both Spark ANSI modes. Run the two builds and two staging A/A arms in turn. Alternate arm and cell order by block. Nine blocks, two warmups and nine retained plans per process give 4,320 processes and 38,880 samples. Bound each process to five minutes and the session to three hours. For the derived ordinary logical median use the same 25 paired members in each arm and block.

For each phase, take the median of individual within-block differences of process medians. The A/A floor is the maximum of the difference in arm medians in absolute value and the half-range of either arm. A tie is within the floor. The targets are stress/wide_400 physical_ns, stress/wide_400 total_ns, paired/correlated_scalar physical_ns, paired/correlated_scalar total_ns, paired/cte_chain physical_ns, paired/cte_chain total_ns, stress/cte_eight physical_ns, paired/having physical_ns, paired/having total_ns, paired/union_all physical_ns, paired/union_all total_ns, stress/join_six total_ns, paired/delta_projection physical_ns, paired/delta_projection total_ns. Each target must improve beyond its floor in at least one ANSI mode, with no target slower in either. Check the other logical, physical and total phases as controls. Hold a candidate with an incomplete comparison, different outputs or a slower control after applying the instruction and state-layout rule. Record all raw samples regardless of the decision.
