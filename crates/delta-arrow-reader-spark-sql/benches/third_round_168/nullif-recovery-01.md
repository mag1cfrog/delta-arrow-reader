# First NULLIF floor-study recovery

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB, native macOS 26.7.3 (25G342).

## Apple Silicon, native macOS

The first NULLIF session stopped in block 4. Its archive contains 4,318 complete process records and 306,864 retained observations. All records pass the per-process sample count, row identity, planning-call and execution-call checks. The last record belongs to the native arm of nullif-column_zero-none-1024 at 144 samples. Both endpoints recorded mains power, High Power mode and an open lid. No power transition or process timeout was recorded. The receipt marked the session incomplete and did not capture the exception that ended it. Its cause is unknown.

Keep [the partial samples](../reports/third-round-168-floor-nullif-620-attempt-01-samples.jsonl.gz) and [the receipt](../reports/third-round-168-floor-nullif-620-attempt-01-receipt.json) separate from the next run. They decide no floor.

The completed planning session produced 408,240 retained plans. All 360 metrics have three measured floors. For 17 metrics the 144-observation schedule met the 3% threshold. The remaining 343 use their lowest measured floor. The [planning table](../reports/third-round-168-floor-planning-attribution-attempt-01-cells.csv), [compressed samples](../reports/third-round-168-floor-planning-attribution-attempt-01-samples.jsonl.gz) and [power receipt](../reports/third-round-168-floor-planning-attribution-attempt-01-receipt.json) record that session.

Restart NULLIF at block 1 with the same release, proof, schedule, session bound and decision rule in the [original protocol](floor-study.md). Verify the host again before timing. On an exception, the receipt will also identify the exception class, routine and line number. A competing process is recorded only if its name appears in the benchmark's predefined list.
