# Attribute the two projection copies inside optimizer rules

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB. Apple Silicon, native macOS 26.7.3 (25G342).

The first [routine table](../reports/second-round-1390-group-a-routines.csv) puts 1.426/1.428 ms of the wide query's physical excess in the second projection optimizer pass, and 0.386/0.384 ms in distribution enforcement. These rule totals contain other work. The [manifest](1390-group-a-optimizer.json) includes the 19 statements with a repeated physical or total gap and a resolved projection optimization or distribution enforcement rule in at least one matching mode.

The [observed driver](group_a_optimizer_detail.py) measures two operations at staging `3b871a14012f7ad01e9356191f86806f1e0190ff`. In logical projection pruning, record the call that copies selected expressions from an owned vector. Distinguish selection of all indices in their exact original order from every other selection. In physical distribution enforcement, record construction, use and release of the projection alias mapping. Distinguish calls with zero parent keys from those with keys. Match each site with an empty timer of the same frequency. Neither probe changes an optimizer's output. Use the canonical release from the first session. Before timing, match 678 complete plan traces and all 152 result exports, including schema, executed types and scan reads, to their committed references. Exclude and report a statement with any difference.

## Apple Silicon, native macOS

Use Rust 1.96.0 release builds on mains power, with the lid open and High Power mode active. Prevent sleep. Verify user-interactive QoS for main and worker threads. macOS chooses the cores. Omit Linux pinning, RSS and address-space limits. Keep other builds and benchmarks idle. Record the power source and lid at both ends and monitor throughout. Preserve any interrupted run separately, then restart at block one.

Use all four configurations per statement, with canonical A, observed A, canonical B and observed B in turn. Reverse cell and arm order in even blocks. Run nine blocks, warm up twice per process and retain nine plans. The complete schedule has 2,736 processes and 24,624 retained plans. Limit each process to five minutes and the session to three hours. Archive all samples and both release receipts.

Apply the [registered planning contrast](1390-group-a.md) for ordinary wall times and observed work. For each event sum its intervals in a sample before taking the process median. A copy is a possible cause only if the ordinary target gap repeats and its Spark-minus-native work exceeds the combined A/A floor and the corresponding empty clock. Check actual calls in both engines. Rank measured work with the other detailed attribution and retain at most three new causes for each target before any product timing. A fork candidate must preserve native results and pass all native timing controls.
