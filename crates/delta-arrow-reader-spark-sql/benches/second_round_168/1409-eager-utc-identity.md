# Check the eager UTC identity during closing attribution

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB. Apple Silicon, native macOS 26.7.3 (25G342).

The original closing repeat found +0.0140 ns/input row for eager TO_UTC_TIMESTAMP with ANSI on (floor 0.0096). The seventeen-release history repeated the endpoint difference (+0.0144, floor 0.0067). The increase from the product before #1771 to the final product was +0.0126 (floor 0.0067), while the #1771 boundary alone was within its floor. This trial isolates the singleton range-proof dispatch added by #1771. Both zones still parse and the output still checks every stored microsecond before tagging.

Measure both literal UTC identities in both ANSI modes. All frozen time conversion statements, six offset and named-zone variants, all available native references and the shared projection remain controls. In particular retain the eight fixed-offset and named-zone cells improved by #1771.

## Apple Silicon, native macOS

The two ordinary Rust 1.96.0 release binaries come from `8c9e33f1284aa73d72323f85c55f764e83d31c29` and `1409de40091affac70f13078fe193f6ba046ad2c`. The first has the same product files as staging `b8aa85e35194b0354a4f1c70bd3f084728205630`. The [paired runner](function_pair.py) checks full results and executed types for every admitted build and mode against the [committed references](1409-eager-utc-identity-references.json). Each query reads one million rows. A discrepancy excludes that shape and must be reported before timing. [Statements](1409-eager-utc-identity-statements.json) and [schedule](1409-eager-utc-identity.json).

Keep the Mac on mains power in High Power mode with the lid open and sleep prevented. Run no competing build or benchmark. Verify user-interactive QoS on the main and worker threads. macOS schedules the cores. Omit Linux CPU pinning, address-space limits and RSS. Monitor power and lid during the session and check both at the start and end. Archive any interrupted samples separately before a restart from block one.

Run nine alternating blocks of before, after and two A/A arms of staging, reversing cells and arms in even blocks. Warm up once and retain nine executions per process. With all 45 cells admitted, the session has 1620 processes and 14,580 retained samples. Limit each process to four minutes and the session to 4 hours. Measure ns per input row above projection. A paired change is the median of nine within-block differences of process medians. Its floor is the maximum of the absolute difference between the A/A arm medians and either arm's half-range. A tie is within the floor.

The Spark targets are `scalar.datetime.to_utc_timestamp`. Each target must improve beyond its floor in at least one ANSI mode and neither mode may regress. No other admitted cell may be slower after the instruction and state-layout rule of #1560. A missing target or an incomplete comparison cannot pass. Hold the candidate with its samples if it misses this rule.
