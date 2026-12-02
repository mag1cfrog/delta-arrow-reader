# The five closing controls reproduced at #1675

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB, native macOS 26.7.3 (25G342).

The five slower Spark cells reproduced between the parent of #1675 and final are build-layout shifts under rule 6. The WIDTH_BUCKET change added a local DataFusion Spark dependency. The measured MAKE_INTERVAL, TRY_MAKE_INTERVAL and LEVENSHTEIN plans call their existing Sail implementations. Retain #1675. [Four-release timing report](closing-168-macos-timeline-1675.md), [raw samples](closing-168-macos-timeline-1675-samples.jsonl.gz).

**Apple Silicon, native macOS.** Positive changes are slower. All values are ns/input row.

| Cell | Original closing change | Closing floor | Change at #1675 | Floor at #1675 |
| --- | ---: | ---: | ---: | ---: |
| MAKE_INTERVAL, ANSI off | +1.382 | 0.542 | +1.294 | 0.740 |
| MAKE_INTERVAL, ANSI on | +1.046 | 0.568 | +1.089 | 0.677 |
| TRY_MAKE_INTERVAL, ANSI on | +0.972 | 0.338 | +0.824 | 0.617 |
| LEVENSHTEIN, ANSI off | +4.021 | 0.816 | +4.092 | 2.591 |
| LEVENSHTEIN, ANSI on | +3.897 | 1.561 | +3.765 | 1.244 |

Both executables produced the same physical plan in every selected configuration, with one partition and 123 input batches. MAKE_INTERVAL and TRY_MAKE_INTERVAL invoke spark_make_interval with one year column and six constants. LEVENSHTEIN receives two string columns. Both plans use the same source, projection and scalar-expression operators.

The linked comparison covers 267 concrete routine pairs and 31,270 instructions. The interval dispatcher's comparison reaches 104 routine pairs and the Spark string dispatcher's reaches 160. Some routines occur in both sets. For calls with ambiguous Rust symbol names, the comparison follows the target of the actual call at that instruction. It checks the target's normalized instructions, the bytes read from constants and the slots used for dynamic dispatch. This comparison resolves 62 linked references, including 128-bit type identifiers, bounded switch tables and the error locations used by the same binaries. All 267 pairs match. The single-partition driver, stream and batch-split success paths also match, including the 121 instructions between the clocks in each copy of the drain routine.

The state comparison pairs 55 linked tables for nine concrete methods. In both executables the interval function occupies 80 bytes, the Spark string function occupies 72, the projection operator occupies 104 and the scalar expression occupies 80. All four align to eight bytes. Two slots in the interval function have different linker names. Their three-instruction and two-instruction bodies match exactly. The source, memory stream and batch-split stream have matching sizes, dispatch slots and accessed offsets. [Physical plans, binary hashes, routine comparisons and state layouts](closing-168-macos-1675-layout.json.gz).

TRY_MAKE_INTERVAL ANSI off and native LEVENSHTEIN fell within this session's parent-to-final floors. The later [date history](closing-168-macos-datetime-history.md) reproduced the TRY_MAKE_INTERVAL ANSI-off shift in these same executables. Native LEVENSHTEIN remains open. The [individual closing judgments](closing-168-macos-recovery-02-judgments.csv) keep those observations separate.

The [general UNNEST trial](closing-168-macos-final-unnest-general.md) also found an interaction on the final dependency graph for LEVENSHTEIN ANSI on and TRY_MAKE_INTERVAL ANSI off. Their #1675 boundary judgments still apply to that pair of executables. Both closing differences remain open.
