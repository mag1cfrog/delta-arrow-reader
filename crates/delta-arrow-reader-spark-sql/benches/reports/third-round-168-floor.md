# Planning and NULLIF floor study

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB, native macOS 26.7.3 (25G342).

The planning and NULLIF schedules are fixed for each metric. The NULLIF restart completed all nine blocks.

Both arms used staging af818a8681e3d3561a3b502351160c00824c5529. Its latest Spark product commit was a9d621dd02c33d336173a55f2bf82a6959afb652. The [original protocol](../third_round_168/floor-study.md) fixes the schedules and pass rule. The [preflight](third-round-168-floor-proof.json.gz) records all 120 planning configurations and the 72 NULLIF cases in three modes. No case was excluded. Planning preflight checks rows, names and executed types. A candidate that changes plan shape also requires a full field-nullability and metadata comparison.

## Planning

Apple Silicon, native macOS. Planning costs and floors are ns per statement. Each of the nine blocks completed all three schedules for all 120 configurations. The 6,480 processes retained 408,240 plans. The independent replay reproduced the per-block medians and every reported floor.

| Metric set | Count | Chosen at 9 | Chosen at 36 | Chosen at 144 | Best floor at most 3% | Best floor above 3% |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Individual statement metrics | 360 | 0 | 8 | 352 | 17 | 343 |
| Ordinary logical median, including both native controls | 4 | 0 | 0 | 4 | 0 | 4 |

The within-arm half-range set the floor for 324 of the 343 direct metrics still above 3%. The difference between arm medians set it for the other 19. The table reports both arm ranges and the limiting term for each cell. The two inventory rows for the ordinary logical median use 144 samples per process. Their floors are 5,604 ns (6.80%) with ANSI off and 8,385.5 ns (10.10%) with ANSI on. Each block uses all 25 ordinary statements at the same count. [Derived metric definition](../third_round_168/derived-planning-floors.md).

[All per-cell costs, floors and schedules](third-round-168-floor-planning-attribution-attempt-01-cells.csv), [compressed samples](third-round-168-floor-planning-attribution-attempt-01-samples.jsonl.gz), [power receipt](third-round-168-floor-planning-attribution-attempt-01-receipt.json).

## NULLIF

Apple Silicon, native macOS. Each attempt started at block 1 with the same release and inputs. The first three attempts supply no cell decision.

| Attempt | Complete blocks | Completed processes | Retained observations | Recorded cause | Evidence |
| ---: | ---: | ---: | ---: | --- | --- |
| 1 | 3 | 4,318 | 306,864 | Exception cause unavailable in first receipt | [Samples](third-round-168-floor-nullif-620-attempt-01-samples.jsonl.gz), [receipt](third-round-168-floor-nullif-620-attempt-01-receipt.json) |
| 2 | 0 | 213 | 1,917 | Host check detected dar | [Samples](third-round-168-floor-nullif-620-attempt-02-samples.jsonl.gz), [receipt](third-round-168-floor-nullif-620-attempt-02-receipt.json) |
| 3 | 0 | 55 | 495 | Host check detected dar | [Samples](third-round-168-floor-nullif-620-attempt-03-samples.jsonl.gz), [receipt](third-round-168-floor-nullif-620-attempt-03-receipt.json) |

All three attempts started and ended on mains power with the lid open and High Power mode active. No power transition was observed. Between attempts 2 and 3 a passive process-name survey detected dar in nine observations over 601 seconds. The next attempt passed the initial check and then encountered dar again. After the maintainer stopped the competing process, a fresh run completed all nine blocks. [Passive host observation](third-round-168-floor-host-observation.json), [first recovery](../third_round_168/nullif-recovery-01.md), [second recovery](../third_round_168/nullif-recovery-02.md).

### Completed NULLIF session

Apple Silicon, native macOS. The 11,664 completed processes retained 734,832 observations across 216 configurations. An independent replay of the raw archive confirmed all 648 cost and floor calculations and each schedule selection. Both endpoints recorded mains power, High Power mode and an open lid. The monitor recorded no transition.

| Retained per process | Configurations at or below 3% | Chosen schedule |
| ---: | ---: | ---: |
| 9 | 3 of 216 | 14 |
| 36 | 15 of 216 | 19 |
| 144 | 166 of 216 | 183 |

48 configurations remain above 3% at their lowest observed floor percentage. The cell table reports the limiting A/A term and both arm ranges.

[Compressed samples](third-round-168-floor-nullif-620-attempt-04-samples.jsonl.gz), [power receipt](third-round-168-floor-nullif-620-attempt-04-receipt.json), [per-cell costs, floors and schedules](third-round-168-floor-nullif-620-attempt-04-cells.csv), [recovery record](../third_round_168/nullif-recovery-03.md).
