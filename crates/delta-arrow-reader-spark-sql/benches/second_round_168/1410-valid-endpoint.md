# Selected INT endpoints after a nullable argument

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB. Apple Silicon, native macOS 26.7.3 (25G342).

The attribution measured 0.938 / 0.932 ns per input row in ANSI off / on to construct identity row and position vectors for already valid selected INT endpoints. The candidate keeps the active rows and appends the selected endpoint directly when every selected INT is valid. Other types, later NULLs and errors take the existing path.

Use the five [array statements](1410-sequence-controls.json) and their [frozen full-row digests and types](1410-sequence-control-references.json). Run the same [paired driver](array_pair.py) for all statements and all three configurations. The Spark targets are `scalar.array.sequence`, `scalar.array.sequence.descending`. All remaining configurations are controls. Compare ordinary releases `9ff36131049c94a2a09d5e441b93da1e86cb7c93` and `f6cc71c997b6ef69c4f60fd0fa37ba021175ceca`. The baseline's product files match staging `d7288773aae9c10b4dd723ef62789228b4199b8a`. The native and Spark plans are recorded with the full-row checks on each binary. Exclude and report a function shape if any row, NULL, executed type or input count differs from the reference.

## Apple Silicon, native macOS

Use the [committed settings](1410-valid-endpoint.json) for nine alternating blocks. Each block runs both releases and two A/A arms of staging. Warm up once and retain nine repetitions per process. A complete session with all controls has 540 processes and 4,860 samples. Bound each process to four minutes and the session to three hours. The Mac stays on mains in High Power mode with the lid open, sleep prevented and no other build or benchmark running. The benchmark verifies user-interactive QoS on the main thread and workers. macOS schedules the cores. Omit Linux affinity, address-space limits and peak RSS. Check power and lid at both ends, monitor transitions and archive an interrupted session separately before restarting from block one.

For each cell take the median of nine paired changes in ns per input row above projection. The floor is the greatest of the absolute difference of the A/A arm medians and the half-range of either arm. A tie is within the floor. Each target must improve beyond its floor in at least one ANSI mode, and neither ANSI mode may regress. No other admitted cell may be slower after the instruction and state comparison in #1560. A missing target or incomplete admitted comparison cannot pass. Keep a held candidate with its results.
