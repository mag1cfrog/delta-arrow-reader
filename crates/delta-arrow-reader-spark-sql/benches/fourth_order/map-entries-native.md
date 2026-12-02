# MAP_ENTRIES against native after the entry-name correction

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB, native macOS 26.7.3 (25G342).

Use the release binary from the corrected staging product named by the session manifest. Run the #1391 million-row MAP_ENTRIES statement in native and both Spark ANSI modes. The previous closing run excluded the statement because the nested fields differed. Admit the corrected case only after its row exporter compares every row and executed type across the three modes.

Use nine blocks with nine samples per process. In odd blocks run native, Spark ANSI off, Spark ANSI on, native A and native B. Reverse that order in even blocks. Keep the per-process projection subtraction. Give each process five minutes and the session two hours. A missing arm leaves the comparison untimable. Keep the compressed samples.

For each Spark mode take the median of the nine paired Spark-minus-native differences. The A/A floor is the maximum of the absolute difference between the two native A/A medians and half the range of either native A/A arm. A change above the floor is slower, below minus the floor is faster, and either endpoint is within. Report a slower Spark result on its performance issue.

Apply the #1560 Mac controls, including mains, High Power mode, open lid, sleep prevention and user-interactive QoS. Check the power source and lid at both ends and monitor them during the session. A transition invalidates the run. Retain its archive separately and start again at block 1 after the conditions recover.
