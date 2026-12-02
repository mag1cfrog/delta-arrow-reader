# FROM_UNIXTIME across the eleven changes after #1620

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB, native macOS 26.7.3 (25G342).

Fourteen releases ran in one session. All four functions agreed across releases within each configuration, including full row values and executed types. DATE_FORMAT already had a Spark-versus-native row mismatch in the original sweep. Its three configurations were excluded in all 14 releases. The other nine configurations completed every block, with 3,240 processes and 9,720 samples. Independent calculation reproduced all 324 decisions. [Protocol](../macos_closing/datetime-history.md), [raw samples](closing-168-macos-datetime-history-samples.jsonl.gz), [audit](closing-168-macos-datetime-history-audit.json).

**Apple Silicon, native macOS.** Each pair below gives the FROM_UNIXTIME change and the later release's A/A floor in ns/input row.

| Source interval | ANSI off change | Off floor | ANSI on change | On floor |
| --- | ---: | ---: | ---: | ---: |
| #1620 to #1621 | +4.077 | 2.579 | +2.559 | 2.789 |
| #1632 to #1633 | +4.218 | 3.409 | +3.400 | 2.556 |
| #1634 to #1649 | +8.449 | 2.814 | +7.843 | 9.027 |
| #1649 to #1655 | -3.884 | 2.688 | -3.830 | 2.412 |
| #1668 to #1674 | +3.121 | 7.954 | +3.250 | 2.910 |
| Original baseline to final | +12.864 | 2.541 | +12.237 | 2.919 |

The early change at #1621 had returned within the #1620 floor by #1632. Both modes were slower at #1633. After #1649 every later revision was slower than #1620 in both modes. #1655 recovered part of that increase. The adjacent #1649 change crossed its floor in ANSI off. The ANSI-on estimate for that same step was inside its larger floor. [All source pairs, controls and floors](closing-168-macos-datetime-history-cells.csv), [individual block values](closing-168-macos-datetime-history-comparisons.json.gz).

Both Spark modes call the second-precision formatter with a UTC timestamp column and the default format. The formatter writes each non-NULL timestamp into an Arrow string builder, then finishes that row by appending an empty suffix. Before #1649 the linked caller supplied just the builder to an 83-instruction empty-suffix implementation. At #1649 the caller grew from 485 to 487 instructions. It supplies a pointer and a zero length to a 105-instruction implementation that also handles nonempty byte sequences. The new length and capacity checks run for each non-NULL row. This identifies the row-finalization call as a cause to test. Its individual share of the whole-query increase requires a trial changing that call alone. [Exact call sites and callees in the measured releases](closing-168-macos-datetime-history-append.json.gz).

TRY_MAKE_INTERVAL ANSI off also reproduced its closing flag at #1675, by +1.006 ns/input row against a floor of 0.386. The binaries for that pair are the same releases already checked for the shared spark_make_interval dispatcher. The physical plan, normalized instructions and state layouts match. This additional cell is a build-layout shift. [Linked comparison](closing-168-macos-1675-layout.md), [individual closing judgments](closing-168-macos-recovery-02-judgments.csv).

The [general UNNEST trial](closing-168-macos-final-unnest-general.md) also found an interaction on the final dependency graph for LEVENSHTEIN ANSI on and TRY_MAKE_INTERVAL ANSI off. Their #1675 boundary judgments still apply to that pair of executables. Both closing differences remain open.
