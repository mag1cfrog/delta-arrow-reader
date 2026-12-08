# Cost of the BINARY REVERSE correction

Apple Silicon, native macOS. MacBook Pro Mac14,6, Apple M2 Max, 32 GiB, macOS 26.7.3.

Compare the staging release immediately before #1830 to the release containing its merge. Build both locally with the same function driver and QoS instrumentation. The driver requests user-interactive QoS on its main and worker threads. macOS chooses the cores. The protocol uses no Linux CPU affinity or kernel counters.

Use the million-row input from the ordinary cost fixture. The previous manifests contain one ARRAY REVERSE statement. The new manifest also includes a STRING column and a BINARY column derived from that string. Before the clock starts, compare the row counts, hash of all result rows, executed SQL types and input projection in both modes with the saved Spark 4.2.0 results. The previous release must return complete correct rows for a timing comparison. Record a failed predecessor as ineligible. The corrected release must match Spark for that cell even when no paired timing is possible. Native controls must agree with Spark and between releases.

Run all eligible configurations in one session under the frozen function-history schedule. In each of nine blocks run both releases plus two independent corrected-release A/A arms. Reverse the order on alternating blocks. Each arm retains nine samples per cell. The per-process time bound is 300 seconds. The session bound is 12 hours. Report execution nanoseconds per input row after subtracting that arm's input projection.

For each cell take the median of the nine within-block corrected-minus-predecessor differences. The floor is the largest of the absolute difference between the two A/A arm medians and half of each A/A arm's range. A difference below minus the floor is faster. A difference above the floor is slower. Both endpoints and the interval between them are within the noise floor. For a slower control whose code should be unchanged, compare its normalized instructions, state layouts and plans. Count the difference as a build-layout shift only when those agree. An ordinary path that remains slower stays open with its owner.

Check AC power, open lid and High Power mode before starting and at the end. Prevent sleep, poll the power state during the session and inspect the power history afterwards. Run with no other build or benchmark. Keep every incomplete attempt and its samples separately, then restart at block one when conditions permit.
