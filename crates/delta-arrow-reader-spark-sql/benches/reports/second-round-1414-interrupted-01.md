# Interrupted window extrema attribution, run 1

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB, native macOS 26.7.3 (25G342).

**Apple Silicon, native macOS.** At 00:52:49 UTC on 2026-12-03 the Mac was on mains power with its lid open. At 00:53:37 UTC it was on battery with the lid closed. The session stopped in block 1. The seven completed MIN_BY processes retained 63 samples. All seven process outputs agree with the records in the [compressed raw archive](second-round-1414-interrupted-01-samples.jsonl.gz).

This session supplies no timing decision for MIN_BY or MAX_BY. The [power and correctness receipt](second-round-1414-interrupted-01-receipt.json.gz) records the transition and eight successful full-result comparisons against Spark 4.2.0. Each comparison covered one million rows and both executed BIGINT columns. A fresh session starts at block 1 under the [committed protocol](../second_round_168/1414-extrema.md). The two builds and correctness references can be reused.
