# Second recovery of the Part E sweep

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB, native macOS 26.7.3 (25G342). Timing tables use **Apple Silicon, native macOS**.

AC power, an open lid and High Power mode were restored at the 01:53 UTC check on December 1. Start a new sweep at block 1 in a fresh directory. Recheck the release binaries, eligibility evidence, SF1 inputs, host controls and both old archive hashes before starting. Staging remains at `ae08b151aba2913447fb0dd8f2736962b8a5bb61`. The two product builds and all admission, scheduling and follow-up rules in [the first recovery protocol](recovery-01.md) apply.

The [#1685 archive](../reports/closing-168-macos-interrupted-sweep.jsonl.gz) retains 31,346 samples with SHA-256 `a5e480b893f6740532dd0dc97eb15e33baaefd8bea8d6a91eeff58c643f8b844`. The [first recovery archive](../reports/closing-168-macos-recovery-01-interrupted-sweep.jsonl.gz) retains 125,462 samples with SHA-256 `eab83d2eac1e0dedcb483c52a44162f900d56143d28f4bb945cb39635db2c968`. Keep both files byte-identical.

Run the sweep, repeat and statements serially, each for nine new blocks. Use the new sweep to select the repeat cases. Each cell needs all nine paired observations from its own session. Compare the median final-minus-original difference with the maximum of the absolute difference between the two A/A medians and half the range of each A/A arm. A delta above the floor is slower, a delta below its negative is faster, and the endpoints are within the floor. A missing block makes a cell untimable. Preserve the raw samples and assess every slower comparison under the [closing rules](protocol.md).
