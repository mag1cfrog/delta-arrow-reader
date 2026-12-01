# First recovery of the Part E sweep

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB, native macOS 26.7.3 (25G342).

The fresh sweep started at block 1 on November 30 at 17:29 UTC under [the committed recovery protocol](../macos_closing/recovery-01.md). The release hashes, eligibility records, fixture, mains power, open lid and High Power mode passed the admission checks. The run finished seven blocks and stopped during block 8. At 01:10:53 UTC on December 1 the Mac recorded a battery transition. At 01:11:09 it reported battery power, a closed lid and power mode 0.

**Apple Silicon, native macOS.**

| Coverage | Count |
| --- | ---: |
| Processes in blocks 1 through 7 | 2,520 |
| Processes in block 8 | 153 |
| Completed three-sample case measurements | 41,820 |
| Partial samples from the native window APPROX_COUNT_DISTINCT timeout | 2 |
| Retained samples across all 2,673 processes | 125,462 |
| Comparisons with nine complete blocks | 0 |

The archived records match each child's output. The 120-second window timeout occurred in the original release's native arm in block 1. Of the 940 otherwise eligible function rows in the historical table, 558 completed seven four-arm blocks and 382 completed eight. None reached the nine-block decision. The repeat and statement clocks had yet to start. [Raw samples](closing-168-macos-recovery-01-interrupted-sweep.jsonl.gz), [receipt and power events](closing-168-macos-recovery-01-interrupted-sweep.json), [coverage of all 1,722 historical rows](closing-168-macos-recovery-01-before-after.csv).

The [earlier #1685 archive](closing-168-macos-interrupted-sweep.jsonl.gz) separately retains its 31,346 samples. Both interrupted sessions remain outside all recovery medians and floors.
