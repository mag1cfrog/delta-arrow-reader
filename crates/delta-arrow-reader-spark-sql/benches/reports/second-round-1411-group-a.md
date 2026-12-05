# INLINE, INLINE_OUTER and ENCODE after the first round

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB. Apple Silicon, native macOS 26.7.3 (25G342).

Both releases matched all 18 full query results and executed types. INLINE returned 937,500 rows. INLINE_OUTER and ENCODE each returned one million. The generator references match the frozen list shape. The UTF-8 reference casts to Binary. All three statements use one million input rows as the denominator.

## Apple Silicon, native macOS

| Statement | ANSI | Inventory target | Spark | Native | Paired gap | Native A/A floor | Result |
| --- | --- | --- | ---: | ---: | ---: | ---: | --- |
| INLINE_OUTER | off | yes | 0.8138 | 0.0462 | 0.7676 | 0.0014 | slower |
| INLINE_OUTER | on | yes | 0.8081 | 0.0462 | 0.7614 | 0.0014 | slower |
| INLINE | off | yes | 2.1155 | 1.7000 | 0.4159 | 0.0676 | slower |
| INLINE | on | yes | 2.1150 | 1.7000 | 0.4150 | 0.0676 | slower |
| ENCODE | on | yes | 0.0926 | 0.0722 | 0.0203 | 0.0015 | slower |
| ENCODE | off | yes | 0.0913 | 0.0722 | 0.0189 | 0.0015 | slower |

Times are ns per input row above projection. Only ordinary releases decide the six native gaps.

## Observed routines

### List projection and expansion

| Statement | Mode | ListField | ChildValidity | RebuildChild | EmptyScan | Aligned | Offsets | OuterValidity | FilterSetup | FilterColumns | NativeFilterRows |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| INLINE | native | - | - | - | - | - | - | - | - | - | - |
| INLINE | spark-off | 0.0738 | - | - | - | 2.0239 | 0.3895 | - | 0.2279 | 1.3699 | - |
| INLINE | spark-on | 0.0744 | - | - | - | 2.0537 | 0.3906 | - | 0.2276 | 1.3946 | - |
| INLINE_OUTER | native | - | - | - | - | - | - | - | - | - | - |
| INLINE_OUTER | spark-off | 0.4194 | 0.0127 | 0.0214 | 0.3389 | 0.4093 | 0.3719 | 0.0113 | - | - | - |
| INLINE_OUTER | spark-on | 0.4195 | 0.0129 | 0.0215 | 0.3399 | 0.4090 | 0.3718 | 0.0113 | - | - | - |

### Encoding

| Statement | Mode | ScalarExpr | ArgumentFields | Encode | Charset | NullRanges | SparseOffsets | EncodeCast | PhysicalCast | NativeCast |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| ENCODE | native | - | - | - | - | - | - | - | 0.0279 | 0.0155 |
| ENCODE | spark-off | 0.1181 | 0.0040 | 0.0948 | 0.0022 | 0.0635 | 0.0578 | 0.0150 | - | - |
| ENCODE | spark-on | 0.1166 | 0.0039 | 0.0931 | 0.0022 | 0.0619 | 0.0565 | 0.0150 | - | - |

Each entry gives the observed median in ns per input row. Parent clocks include their children. A dash marks a routine with no calls. The phase table includes all 33 clocks, their A/A floors, call counts and visited rows.

The [streaming filter supplement](second-round-1411-group-a-filter.md) measured 1.5774 ns per input row in the native Arrow filter (floor 0.0172). The first observer clocked a helper the stream bypasses. The supplement retains 972 samples separately from the original 2,916.

## Registered causes

1. Both generator plans visit every adjacent offset to verify a unit step before reusing the BIGINT child. The guard costs 0.390 and 0.391 ns per input row for INLINE and 0.372 in both modes for INLINE_OUTER. The native references use projections of the frozen values. Try testing fixed-size groups of adjacent offsets in the DataFusion physical-plan fork. Keep the full predicate for slices, empty lists and lists with more than one element. Include the native aligned UNNEST and general STACK controls.
2. INLINE_OUTER also checks each adjacent offset for equality during list-field projection. This second scan costs 0.339 and 0.340 ns per input row. Try testing several adjacent pairs together in Sail's existing empty-list guard. Preserve both offset widths and the existing mask builder when a list is empty. The earlier change moved the empty-list mask out of CASE. It did not address the scan inside that mask.
3. ENCODE prepares two argument fields per batch although its UTF-8 charset is fixed for the entire statement. Argument-field preparation took 0.00399 and 0.00394 ns per input row. One batch clock with the same call count cost about 0.00215 and 0.00213. The charset string comparison alone was close to that clock overhead. Try binding the literal charset when planning an ENCODE on a Utf8 column. Keep the checked NULL-range handling and original encoder for the same inputs. DECODE and the existing sparse-offset implementation stay on their recorded paths.

The native cast cost 0.01546 ns per input row and the Spark cast 0.01504 and 0.01502. The preceding group B trial already reduced sparse NULL-offset work. The first-round child-buffer trial addressed validity reuse. Repeating either operation would overlap a previous cause.

The Mac stayed on mains with the lid open. The nine blocks completed 324 processes and retained 2,916 samples. See the [protocol](../second_round_168/1411-group-a.md), [elapsed times](second-round-1411-group-a-elapsed.csv), [paired gaps](second-round-1411-group-a-gaps.csv), [phase measurements](second-round-1411-group-a-phases.csv), [full result checks and plans](second-round-1411-group-a-proof.json.gz), [power receipt](second-round-1411-group-a-session.json.gz), [raw samples](second-round-1411-group-a-samples.jsonl.gz).
