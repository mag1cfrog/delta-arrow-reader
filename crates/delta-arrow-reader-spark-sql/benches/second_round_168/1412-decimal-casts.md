# Decimal cast attribution for the division and rounding statement

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB. Apple Silicon, native macOS 26.7.3 (25G342).

The first arithmetic observer groups the cast of the DECIMAL(15,2) input and the cast of the DECIMAL(21,2) rounded result into one interval. This follow-up [observer](numeric_decimal_profile.py) distinguishes their input precisions. A separate counter catches any other decimal precision. The integer divisor cast retains its own counter. Use the [frozen statement](1412-decimal-casts-statements.json) and commit the raw samples for each session separately.

## Apple Silicon, native macOS

Use the same ordinary binary and product sources as the [group B protocol](1412-group-b.md). Check the three configurations of each release against every committed row and executed type before timing. A mismatch excludes the statement. The [schedule](1412-decimal-casts.json) uses nine blocks, four alternating arms and one warmup plus nine retained executions per process. Reverse arms and modes in even blocks. The full session has 108 processes and 972 retained samples. Limit each process to four minutes and the session to one hour.

Use mains power, High Power mode, an open lid, sleep prevention and user-interactive QoS. macOS schedules the cores. Omit Linux affinity, resource limits and RSS. Run no competing build or benchmark. Check power and lid throughout and at both ends. Archive any interruption separately before restarting at block one.

Use the arithmetic protocol's paired medians and per-phase A/A floors. A phase is resolved only when its median exceeds its floor. Verify the two decimal cast counters each visit one million values per retained Spark execution and the unexpected precision count is zero. Report any missing or unexpected phase as unresolved. Retain the first session's ordinary gap decisions for all 17 inventory rows. This session measures the individual casts.
