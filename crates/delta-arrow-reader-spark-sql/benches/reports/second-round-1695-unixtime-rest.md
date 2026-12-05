# Default FROM_UNIXTIME across release graphs

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB. Apple Silicon, native macOS 26.7.3 (25G342).

All 7 releases agreed with the committed one-million-row reference and executed types in native and both Spark ANSI modes. All nine blocks completed on mains with the lid open. The archive contains 4,617 retained observations from 513 processes.

## Apple Silicon, native macOS - release pairs

The change is the median paired difference in ns per input row after projection subtraction. Each parenthesis gives the later release's A/A floor.

| Earlier | Later | Native change (floor) | ANSI off change (floor) | ANSI on change (floor) |
| --- | --- | ---: | ---: | ---: |
| baseline | baseline_suffix | +0.187 (0.866) | +0.390 (0.942) | -0.032 (1.771) |
| baseline | prior | +3.816 (2.899) | +12.243 (2.714) | +11.789 (1.640) |
| prior | post | -4.251 (1.601) | -7.452 (1.236) | -8.543 (1.976) |
| baseline | post | -0.744 (1.601) | +4.610 (1.236) | +3.014 (1.976) |
| baseline_suffix | fixed_1632 | -0.673 (1.662) | +3.184 (2.606) | +3.183 (2.076) |
| fixed_1632 | fixed_1633 | +0.379 (1.162) | +0.696 (3.037) | +1.683 (2.518) |
| fixed_1633 | post | -0.486 (1.601) | -0.512 (1.236) | -0.982 (1.976) |
| baseline_suffix | post | -0.495 (1.601) | +3.813 (1.236) | +3.003 (1.976) |
| post | current | +1.365 (1.717) | -1.648 (1.669) | -0.457 (1.285) |
| baseline | current | +0.546 (1.717) | +3.783 (1.669) | +2.603 (1.285) |

## Apple Silicon, native macOS - effect of the suffix

All values are ns/input row. The interaction subtracts the old graph's suffix effect from the later graph's effect within the same block.

| Mode | Suffix on original graph | Suffix on later graph | Paired interaction | Combined floor |
| --- | ---: | ---: | ---: | ---: |
| native | +0.187 | -4.251 | -4.477 | 2.467 |
| spark-off | +0.390 | -7.452 | -7.918 | 2.178 |
| spark-on | -0.032 | -8.543 | -8.992 | 3.747 |

## Release and code evidence

- baseline. Source `70a77d2df0ab6a475211a361c6e5048f01c73df3`. Measured binary `cff266f3bd4e9c8e845c1fa6fadaa6123aa02800936fb622881ee61ffe04d903`. [Full row and type checks](second-round-1695-unixtime-rest-proof-baseline_suffix.json.gz).
- baseline_suffix. Source `70a77d2df0ab6a475211a361c6e5048f01c73df3` with only the #1690 formatter change applied. Measured binary `403e8564113b6ec6fe4b52cd641c0f8fd6fee2e232ecdcd628c099a7c8e230b3`. [Full row and type checks](second-round-1695-unixtime-rest-proof-baseline_suffix.json.gz).
- fixed_1632. Source `c9dbe4912cc758803c33cce611c3875f80970f1f` with only the #1690 formatter change applied. Measured binary `ba63bff976aa918e3d0bf5b268cda2a6a3451a9fe4a40233621414bda60180ff`. [Full row and type checks](second-round-1695-unixtime-rest-proof-fixed_1632.json.gz).
- fixed_1633. Source `5f00be1a491a7a22635eaaec851c5451a1843025` with only the #1690 formatter change applied. Measured binary `f69cf6ff11a4853df273813c0ad106a584588057bb9160afa9ecbbad715820e0`. [Full row and type checks](second-round-1695-unixtime-rest-proof-fixed_1633.json.gz).
- prior. Source `ced1c29dbd34b939aca7456ec2a6a432b7507357`. Measured binary `921d24e87b1d35a73a7591857de47d90613f682f318aed8d6095079f8bc191b1`. [Full row and type checks](second-round-1695-unixtime-rest-proof-prior.json.gz).
- post. Source `56bff03250d732b1f025b0794253c4a98dd75622`. Measured binary `7c202d84e745d4e21a812d2c56aa1db712fc5c7302a0ed25976ee3cbeb0ebe1d`. [Full row and type checks](second-round-1695-unixtime-rest-proof-post.json.gz).
- current. Source `5edfc7e18842de9b25f8f5fd9fdadf769d91b2af`. Measured binary `3f2813636e68876f3960d7a2456bf506cc8019c3a2f9077d186a49a46a48c18b`. [Full row and type checks](second-round-1695-unixtime-rest-proof-current.json.gz).

The original baseline executables were rebuilt from the pinned source. The original ten-target receipt recorded a measured binary beginning b09c7620b2e8. This one-target rebuild begins cff266f3bd4e. Their Rust version, recipe and measured driver digest agree. The pre-#1690 release ced1c29d was also rebuilt. Its historical timing executable began edbb6a018a94 and this rebuild begins 921d24e87b1d. The historical #1690 candidate timing executable beginning 7c202d84e745 matched the archived checksum. Every timing comparison in the tables uses observations from this session.

The frozen Spark plan applies the default second formatter to a UTC Timestamp(Second). The #1633 arithmetic change and the earlier STRING-only minute formatter run on other expression paths. The [normalized routine comparison](second-round-1695-unixtime-rest-layout.json.gz) binds the formatter and dispatcher to each measured binary. A different linked body alone cannot establish a source cause.

## Finding

With the suffix fixed, the original graph to #1632 increased by +3.184 ns/input row with ANSI off (floor 2.606) and +3.183 with ANSI on (floor 2.076). The #1632 to #1633 changes of +0.696 and +1.683 were inside floors of 3.037 and 2.518. The original baseline to #1690 still increased by +4.610 and +3.014, and the current release exceeded that original baseline by +3.783 and +2.603. The suffix itself changed the original graph by +0.390 and -0.032, both within their floors. The increase was already present by #1632. A second session examines the 22 intervening product releases with the same suffix.

On the original graph the row-suffix change produced identical normalized code in the 2,601-instruction DATE_FORMAT dispatcher and 620-instruction second formatter. On the later graph the second formatter changed from 487 instructions before #1690 to 559 after it. With the suffix fixed the 620-instruction baseline formatter had already changed to 559 instructions by #1632. This comparison narrows the interval but does not isolate the cost of an individual source edit.

The native control also shows a graph-by-suffix interaction of -4.477 ns/input row (combined floor 2.467). The Spark interaction therefore includes sensitivity to the linked executable and cannot be assigned in full to the row operation.

The physical dispatch selects the second formatter in both binaries. Of the 61 fewer instructions in its later compiled body, 41 belong to the NULL append and its capacity-growth path moving out of the caller. On a non-NULL row the conversion-through-write sequence is 81 versus 79 instructions. Calendar construction, UTC offset lookup, checked offset addition, numeric field formatting, the formatting writer and Arrow's string writer have identical normalized instructions at the bound call sites. The timestamp conversion routine changes from 277 to 281 instructions, with the first difference on the selected Second path. These observations identify differences in code shape, without assigning the elapsed time to any one instruction. [Executed call sites, normalized digests and writer layouts](second-round-1695-unixtime-rest-hot-loop.json.gz).

[Preregistered protocol](../second_round_168/1695-unixtime-rest.md), [all decisions](second-round-1695-unixtime-rest-cells.csv), [block values](second-round-1695-unixtime-rest-comparisons.json.gz), [session and power record](second-round-1695-unixtime-rest-session.json.gz), [compressed raw samples](second-round-1695-unixtime-rest-samples.jsonl.gz).
