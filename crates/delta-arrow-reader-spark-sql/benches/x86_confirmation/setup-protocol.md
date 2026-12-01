# Step 1. Verify the x86 inputs and exercise the runners

Linux x86, GMKtec NucBox K8 Plus, AMD Ryzen 7 8845HS, mains-powered desktop.
Kernel 7.2.14-100.fc43.x86_64. CPUs 2, 3, 4 and 5 each report the powersave
governor. Compiler: rustc 1.98.1 (48a229cea 2026-09-01).

Use a detached checkout at After, `ced1c29dbd34b939aca7456ec2a6a432b7507357`.
Read the closing inventories from staging at
`ae08b151aba2913447fb0dd8f2736962b8a5bb61`. Run the locked Spark workspace
test suite once. Verify both Delta logs, the source manifest, file membership,
byte lengths and the contents of every SF1 Parquet file against the #1380
receipt. Regenerate using its companion commands if verification fails.

Compile the release drivers using the locked workspace and its existing
functions benchmark target. Generate the Mac recipe's SQL selection and
sample-count adapters in a scratch directory. Retain Linux VmHWM and the
original Tokio runtimes. Compile the stock CLI from the same checkout.
Record hashes of the drivers used for the checks.

## Self-check

Run `setup_check.py RELEASE PROOF BASE_SF1 SNAPSHOT STOCK_CLI OUTPUT` in an idle
session. The child and its threads run on CPUs 2-5 under the 12 GiB address
space limit. Record peak RSS per process. Check the complete data source
before running any SF1 cell. Each preflight or measured child has a 300-second
limit unless the frozen cell specifies a shorter limit.

Exercise the seven noise-study cells from the Mac manifest, plus the execution,
DATE cast, ordinary planning, regression window and NULLIF recheck entry
points. Check successful function modes and native equality where applicable.
For SF1 compare the decoded Arrow output across applicable modes, including
schema and exact row count. For planning require four matching configurations
and no extra Delta I/O. For NULLIF require the formula and matching IPC values
in all three modes. Verify one complete typed function export twice with the separate proof executable.
Run three retained samples through each of these entry
points and keep all of them. Exercise the dedicated pending RANGE and ordinary
RANGE controls, the reduced input function driver and the stock CLI trivial
query. These checks validate the harness. They yield no performance decisions.

Pass requires the workspace tests, the receipt verification and all runner
checks to succeed. An incomplete session supplies no decision. Keep its
samples in a separate compressed archive and restart the checks at the first
cell. Preserve a reproducible product mismatch for the issue rather than
changing the frozen answer.

Run the two scheduler self-checks after the entry-point checks. Feed one
full-input LEFT function through the shard controller in all three modes.
Feed the checked sparse NULLIF case through the statement controller. Use
After for both builds, nine alternating blocks and three retained samples.
The schedules and pass rules are in `setup-shard.json` and `setup-pair.json`.
Keep the raw samples. The objective is to exercise both controllers through
their result tables.
