# UTF-8 DECODE on contiguous binary input

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB. Apple Silicon, native macOS 26.7.3 (25G342).

The ordinary and observed releases matched 6 of 6 full references. Both builds read and returned one million rows. Native and both ANSI modes returned the same Utf8 values. [Typed output checks and physical plans](second-round-1411-group-b-proof.json.gz).

## Apple Silicon, native macOS

The ordinary release determines the gap to native. Each time is in ns per input row above projection. The gap is paired within a block.

| Function | ANSI | Spark | Native | Paired gap | Native A/A floor | Decision |
| --- | --- | ---: | ---: | ---: | ---: | --- |
| DECODE | off | 1.102 | 0.947 | 0.160 | 0.060 | slower |
| DECODE | on | 1.093 | 0.947 | 0.143 | 0.060 | slower |

## Attribution

Measured costs are ns per input row. Nested phases are inclusive. The empty clock measures timer overhead at the same batch boundary.

| Phase | Native | ANSI off | ANSI on |
| --- | ---: | ---: | ---: |
| Project | 0.9395 (0.3749) | 1.1770 (0.0923) | 1.1848 (0.0645) |
| ScalarExpr | no calls | 1.1175 (0.0911) | 1.1296 (0.0613) |
| Decode | no calls | 1.1029 (0.0906) | 1.1143 (0.0614) |
| Charset | no calls | 0.0023 (0.0001) | 0.0023 (0.0002) |
| NullRanges | no calls | 0.1980 (0.0374) | 0.2024 (0.0275) |
| InvertBitmap | no calls | 0.0110 (0.0090) | 0.0145 (0.0056) |
| RunEndpoints | no calls | 0.1741 (0.0256) | 0.1789 (0.0202) |
| SparkCast | no calls | 0.8795 (0.0536) | 0.8926 (0.0434) |
| Fallback | no calls | no calls | no calls |
| PhysicalCast | 0.9108 (0.3554) | no calls | no calls |
| NativeCast | 0.9019 (0.3522) | no calls | no calls |
| EmptyClock | no calls | 0.0022 (0.0001) | 0.0021 (0.0002) |

Parentheses give the phase A/A floor. The physical cast and the UDF both call Arrow for UTF-8 validation and conversion.

The NULL storage check ran once per input batch, 123 times per query. In ANSI off/on it took 0.1980/0.2024 ns per input row. Visiting NULL-run endpoints took 0.1741/0.1789. Constructing the inverted bitmap took 0.0110/0.0145, compared with 0.0022 for the empty clock. All visible bytes were valid. The row decoder had zero calls. The two Arrow conversion callers measured 0.8795/0.8926 in Spark and 0.9019 in native. The native conversion had a 0.3522 floor, so the experiment does not resolve a difference between those callers.

The named cause is the traversal of sparse NULL offsets through a temporary inverted bitmap and its run iterator. The frozen input has 62,500 isolated NULLs and no hidden payload. One trial will visit the NULL positions in the original validity words when at most one in eight positions is NULL. At every such position the adjacent byte offsets must agree. The current endpoint check will handle denser inputs. The shared guard also runs in ENCODE. Include it and binary TO_CHAR and TO_VARCHAR as controls. The charset test was close to the empty clock, so it supplies no separate cause.

## Session

Nine blocks completed from 2026-12-04T01:19:25.421662+00:00 to 2026-12-04T01:21:33.923742+00:00. The Mac stayed on mains power with its lid open. The session retained 972 samples from 108 processes.

The [protocol](../second_round_168/1411-group-b.md) preceded the first block. [Observed phase costs, floors and counts](second-round-1411-group-b-phases.csv), [Paired gaps](second-round-1411-group-b-gaps.csv), [Elapsed costs](second-round-1411-group-b-elapsed.csv), [Power record and binary receipts](second-round-1411-group-b-session.json.gz), [Raw samples](second-round-1411-group-b-samples.jsonl.gz).
