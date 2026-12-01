# Step 1. Linux x86 setup

Linux x86, GMKtec NucBox K8 Plus, AMD Ryzen 7 8845HS, mains power.
Kernel 7.2.14-100.fc43.x86_64, rustc 1.98.1 (48a229cea 2026-09-01).
CPUs 2-5 had the powersave governor. Each measured child had a 12 GiB address-space limit.

The detached After build at `ced1c29dbd34b939aca7456ec2a6a432b7507357`
passed 3,352 workspace tests across 252 suites, with 3 ignored and 0 failures.
The inputs came from the closing inventories at `ae08b151`. The six SF1 Parquet
files matched the Linux receipts, including 6,001,215 rows and 3,808,281,862
data bytes. The manifest, both version-0 Delta logs and every file checksum
matched. [Test receipt](../x86_confirmation/setup/workspace-tests.json) and
[fixture receipt](../x86_confirmation/setup/sf1.json).

| Linux x86 runner check | Result |
| --- | --- |
| Typed function export | Two runs of the After proof binary returned identical LEFT values on the same one million inputs, including the executed types. |
| Function, planning, Delta execution and NULLIF | All 12 selections passed preflight and three retained iterations. The set includes parser and string workloads, a DATE cast, the regression window and NULLIF recheck. |
| RANGE, reduced inputs and CLI | The pending and ordinary RANGE controls, reduced-input function and stock CLI trivial query passed. |
| Function shard scheduler | Nine blocks, 108 processes, three configurations, 324 retained samples. |
| Statement scheduler | Nine blocks, 36 processes, 108 retained samples for the sparse NULLIF statement. |
| Restricted function | REGEXP_REPLACE returned equal values and executed types on one million rows with the input string truncated to six characters, with nine retained samples across native and both ANSI modes. |

The entry checks verified decoded Delta results, source consumption, row counts
and executed types where applicable. Every timing process in both scheduler
checks reported peak RSS. The self-checks establish that the runner can deliver
each kind of sample. The platform comparisons begin with the noise study.
[Protocol](../x86_confirmation/setup-protocol.md),
[compressed evidence and binary receipts](../x86_confirmation/setup/).
