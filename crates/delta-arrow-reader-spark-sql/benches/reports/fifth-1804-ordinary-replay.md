# Ordinary SQL replay for #1804

Apple Silicon, native macOS. Mac14,6, Apple M2 Max, macOS 26.7.3.

## Before the corrections

At staging commit `257d5994fe7d2e504de6b294fdd2d8da5240f717`, the replay
reproduced all 90 archived differences. Each of the 45 statements ran once
with ANSI off and once with ANSI on. Of the 45 statements, 24 differed in
their rows, 33 differed in their executed type, and 12 differed in both.

The replay selected the statement IDs in the [archived differences](../fourth_order/registration_review/ordinary-differences.json.gz),
executed their SQL with the [staging runner](../fourth_order/registration_review/replay.rs),
and compared the resulting Arrow IPC batches against the Spark 4.2.0
reference with the [original comparator](../fourth_order/registration_review/compare.py).
All 90 records matched the archive field for field, including the rows and
types from both engines.
