# Part E recovery from block 1

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB, native macOS 26.7.3 (25G342). Timing tables use **Apple Silicon, native macOS**.

Start a fresh function sweep at block 1. The original interrupted session from #1685 has 668 processes and 31,346 retained samples. Its [archive](../reports/closing-168-macos-interrupted-sweep.jsonl.gz) has SHA-256 `a5e480b893f6740532dd0dc97eb15e33baaefd8bea8d6a91eeff58c643f8b844`. Keep it intact. Write the new sweep, repeat and statement records to separate fresh directories. Use only records from the applicable recovery session in each paired decision.

## Admission

The staging head at authorization is `ae08b151aba2913447fb0dd8f2736962b8a5bb61`. Its changes since the measured final source `ced1c29dbd34b939aca7456ec2a6a432b7507357` are confined to the closing adapter and reports. Use the two sets of native release binaries recorded in #1685. Before block 1 verify their hashes, the six SF1 files and both Delta logs, the retained typed preflight and the archived interruption against the committed receipts. Use the same 471 eligible functions and all 394 eligible statement configurations. Retest the original timeout under the same bound.

Check AC power, High Power mode, an open lid and the absence of competing builds and benchmarks before starting each session. The existing controller checks the machine, power and competing processes before each child, holds caffeinate, and requests user-interactive QoS. macOS selects the cores. Check the power history for sleep or a battery transition across each session, including during its last child. If the conditions fail, retain the interrupted session as its own archive and report its coverage.

## Schedule and decision

Apply the [original protocol](protocol.md) and [settings](settings.json). Run the sweep, repeat and statements serially. Each starts at block 1 and runs nine blocks. Preserve the original order rotations, sample counts, warmups, time limits and three configurations, with original, final and two final A/A arms. Select the nine-sample repeat from the original repeat cases and all newly slower-than-native functions in the recovery sweep. Use the fresh sweep file to make this selection.

For every eligible comparison take the median of the nine paired final-minus-original block differences. The floor is the maximum of the absolute difference between the two A/A medians and half the range of each A/A arm. A delta strictly above the floor is slower, a delta strictly below its negative is faster, and both endpoints are within the floor. A missing arm or block makes the cell untimable. Retain partial samples and record the reason.

Publish all compressed raw samples and the final table alongside the earlier report. Attribute each slower comparison, including controls and rows selected for the repeat. Use the rule 6 instruction and state-layout comparison where applicable. An attributed regression needs a fix or revert followed by a paired check of the affected cell and controls. Keep outstanding Mac and Linux x86 work explicit in the #168 record.
