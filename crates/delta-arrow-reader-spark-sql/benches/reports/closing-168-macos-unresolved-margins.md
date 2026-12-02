# Seven closing differences below the replay floors

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB, native macOS 26.7.3 (25G342).

Seven closing comparisons crossed their original floors. Two later sessions compared the original and staging products again. In both sessions all seven paired changes were within their respective floors. No single product change can be assigned from those replays. All seven original differences remain open for x86 confirmation.

**Apple Silicon, native macOS.** Each entry gives the paired change and its A/A floor. Both builds ran together in each session.

| Cell | Unit | Closing change / floor | Four-release replay | Baseline and staging in general UNNEST trial |
| --- | --- | ---: | ---: | ---: |
| ARRAY_INTERSECT spark-off | ns/input row | +2.844 / 1.209 | +2.532 / 8.544 | +2.938 / 6.127 |
| SPACE spark-on | ns/input row | +0.566 / 0.464 | +0.519 / 0.967 | +0.360 / 1.381 |
| XPATH spark-off | ns/input row | +332.573 / 138.504 | +4.446 / 136.762 | -0.460 / 175.683 |
| XPATH spark-on | ns/input row | +327.680 / 83.076 | -8.673 / 111.149 | +10.178 / 173.751 |
| HLL_UNION_AGG spark-off | ns/input row | +18.425 / 12.082 | -7.154 / 31.911 | -9.077 / 39.296 |
| IN-1000 physical spark-off | ns/statement | +313167.000 / 283208.000 | +412917.000 / 565833.000 | +61417.000 / 502479.000 |
| IN-1000 physical spark-on | ns/statement | +301000.000 / 271125.500 | +304375.000 / 617729.500 | +146209.000 / 425562.000 |

Both isolated IN-1000 physical comparisons at #1568 and #1620 were within their floors. Restoring the shared filter constructor on the final graph also left both IN-1000 measurements within their floors. The measured planning improvements on other statements stand. [#1568 replay](closing-168-macos-isolate-1568.md), [#1620 replay](closing-168-macos-isolate-1620.md), [final dependency graph](closing-168-macos-final-unnest-general.md).

The [four-release table](closing-168-macos-timeline-1675-closing-flags.csv) includes each intermediate source pair. The [three-build table](closing-168-macos-final-unnest-general-closing-flags.csv) also includes candidate comparisons for every original flag.
