# Second-round attribution for UTC, fixed offsets and Los Angeles

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB. Apple Silicon, native macOS 26.7.3 (25G342).

The two release binaries passed 48 full-result comparisons. Every query preserved its million ID/value pairs, NULLs and executed types. The proof-only statement verified the common projection against the closing UTC identity result in all three configurations. Both power checks recorded mains power and an open lid. The transition monitor recorded no changes across the nine blocks.

## Apple Silicon, native macOS

Each value is ns per input row. For UTC, the reference is the native increment above projection. For Los Angeles and fixed offsets, the reference column shows the projection cost, and the gap is the Spark query time above that projection. The gap column uses paired samples. Only the ordinary binary decides whether a gap exceeds its floor.

| Statement | ANSI | Comparison | Spark above projection | Reference | Paired gap | Floor | Judgment |
| --- | --- | --- | ---: | ---: | ---: | ---: | --- |
| `convert_timezone` | off | native increment | 0.1550 | 0.0746 | +0.0802 | 0.0027 | slower |
| `convert_timezone` | on | native increment | 0.1561 | 0.0746 | +0.0817 | 0.0027 | slower |
| `convert_timezone.los_angeles` | off | projection | 22.0018 | 0.1374 | +22.0018 | 0.2920 | slower |
| `convert_timezone.los_angeles` | on | projection | 22.0684 | 0.1391 | +22.0684 | 0.6744 | slower |
| `convert_timezone.offset` | off | projection | 21.5127 | 0.1372 | +21.5127 | 0.1975 | slower |
| `convert_timezone.offset` | on | projection | 21.5721 | 0.1371 | +21.5721 | 0.3646 | slower |
| `from_utc_timestamp` | off | native increment | 0.5715 | 0.0483 | +0.5229 | 0.0019 | slower |
| `from_utc_timestamp` | on | native increment | 0.5700 | 0.0483 | +0.5218 | 0.0019 | slower |
| `from_utc_timestamp.los_angeles` | off | projection | 1.4361 | 0.1358 | +1.4361 | 0.0315 | slower |
| `from_utc_timestamp.los_angeles` | on | projection | 1.4402 | 0.1373 | +1.4402 | 0.0419 | slower |
| `from_utc_timestamp.offset` | off | projection | 1.1398 | 0.1373 | +1.1398 | 0.0292 | slower |
| `from_utc_timestamp.offset` | on | projection | 1.1386 | 0.1355 | +1.1386 | 0.0507 | slower |
| `to_utc_timestamp` | off | native increment | 0.5700 | 0.0480 | +0.5230 | 0.0029 | slower |
| `to_utc_timestamp` | on | native increment | 0.5693 | 0.0480 | +0.5228 | 0.0029 | slower |
| `to_utc_timestamp.los_angeles` | off | projection | 1.4496 | 0.1372 | +1.4496 | 0.0513 | slower |
| `to_utc_timestamp.los_angeles` | on | projection | 1.4442 | 0.1366 | +1.4442 | 0.0312 | slower |
| `to_utc_timestamp.offset` | off | projection | 1.1279 | 0.1378 | +1.1279 | 0.0513 | slower |
| `to_utc_timestamp.offset` | on | projection | 1.1401 | 0.1365 | +1.1401 | 0.0400 | slower |

## Apple Silicon, native macOS: routine costs

The observer clocked each query and its projection independently. The values below are paired differences in ns per input row. For the UTC queries they include a second subtraction for the native routine. The phase table gives every reading, its A/A bound, the number of calls and the sum of the input lengths supplied to those calls. A short-circuit scan can visit fewer values than its input length.

| Statement | ANSI | Routine or phase | Difference | Floor | Query calls | Projection calls |
| --- | --- | --- | ---: | ---: | ---: | ---: |
| `convert_timezone` | off | ArgumentFields | +0.0049 | 0.0001 | 123.0 | 0.0 |
| `convert_timezone` | off | HigherOrder | +0.1943 | 0.0079 | 123.0 | 0.0 |
| `convert_timezone` | off | IdentityLambda | +0.0687 | 0.0019 | 123.0 | 0.0 |
| `convert_timezone` | off | LambdaParameters | +0.0107 | 0.0007 | 123.0 | 0.0 |
| `convert_timezone` | off | NtzRetag | +0.0034 | 0.0002 | 123.0 | 0.0 |
| `convert_timezone` | off | SessionZoneParse | +0.0029 | 0.0004 | 123.0 | 0.0 |
| `convert_timezone` | off | ToNtz | +0.0159 | 0.0008 | 123.0 | 0.0 |
| `convert_timezone` | on | ArgumentFields | +0.0050 | 0.0002 | 123.0 | 0.0 |
| `convert_timezone` | on | HigherOrder | +0.1955 | 0.0059 | 123.0 | 0.0 |
| `convert_timezone` | on | IdentityLambda | +0.0689 | 0.0017 | 123.0 | 0.0 |
| `convert_timezone` | on | LambdaParameters | +0.0107 | 0.0006 | 123.0 | 0.0 |
| `convert_timezone` | on | NtzRetag | +0.0034 | 0.0002 | 123.0 | 0.0 |
| `convert_timezone` | on | SessionZoneParse | +0.0028 | 0.0004 | 123.0 | 0.0 |
| `convert_timezone` | on | ToNtz | +0.0160 | 0.0004 | 123.0 | 0.0 |
| `convert_timezone.los_angeles` | off | CaptureTake | +1.0714 | 0.0215 | 123.0 | 0.0 |
| `convert_timezone.los_angeles` | off | CompactValues | +10.4129 | 0.1918 | 123.0 | 0.0 |
| `convert_timezone.los_angeles` | off | CopyIndices | +0.5345 | 0.0227 | 369.0 | 0.0 |
| `convert_timezone.los_angeles` | off | FirstLambda | +0.5849 | 0.0167 | 123.0 | 0.0 |
| `convert_timezone.los_angeles` | off | RetainAll | +1.9895 | 0.0490 | 246.0 | 0.0 |
| `convert_timezone.los_angeles` | off | RetainPartial | +11.7651 | 0.2262 | 123.0 | 0.0 |
| `convert_timezone.los_angeles` | off | ScatterIndices | +0.6284 | 0.0250 | 123.0 | 0.0 |
| `convert_timezone.los_angeles` | off | ScatterTake | +4.0579 | 0.0325 | 123.0 | 0.0 |
| `convert_timezone.los_angeles` | off | SecondLambda | +0.7976 | 0.0206 | 123.0 | 0.0 |
| `convert_timezone.los_angeles` | off | Select | +16.6620 | 0.3430 | 123.0 | 0.0 |
| `convert_timezone.los_angeles` | off | ThirdLambda | +1.3428 | 0.0375 | 123.0 | 0.0 |
| `convert_timezone.los_angeles` | on | CaptureTake | +1.0670 | 0.0133 | 123.0 | 0.0 |
| `convert_timezone.los_angeles` | on | CompactValues | +10.4045 | 0.1000 | 123.0 | 0.0 |
| `convert_timezone.los_angeles` | on | CopyIndices | +0.5321 | 0.0094 | 369.0 | 0.0 |
| `convert_timezone.los_angeles` | on | FirstLambda | +0.5832 | 0.0081 | 123.0 | 0.0 |
| `convert_timezone.los_angeles` | on | RetainAll | +1.9876 | 0.0189 | 246.0 | 0.0 |
| `convert_timezone.los_angeles` | on | RetainPartial | +11.7547 | 0.1106 | 123.0 | 0.0 |
| `convert_timezone.los_angeles` | on | ScatterIndices | +0.6231 | 0.0169 | 123.0 | 0.0 |
| `convert_timezone.los_angeles` | on | ScatterTake | +4.0451 | 0.0971 | 123.0 | 0.0 |
| `convert_timezone.los_angeles` | on | SecondLambda | +0.8031 | 0.0167 | 123.0 | 0.0 |
| `convert_timezone.los_angeles` | on | Select | +16.6349 | 0.1503 | 123.0 | 0.0 |
| `convert_timezone.los_angeles` | on | ThirdLambda | +1.3375 | 0.0135 | 123.0 | 0.0 |
| `convert_timezone.offset` | off | CaptureTake | +1.0702 | 0.0624 | 123.0 | 0.0 |
| `convert_timezone.offset` | off | CompactValues | +10.1690 | 0.5765 | 123.0 | 0.0 |
| `convert_timezone.offset` | off | CopyIndices | +0.4828 | 0.0416 | 369.0 | 0.0 |
| `convert_timezone.offset` | off | FirstLambda | +0.5338 | 0.0318 | 123.0 | 0.0 |
| `convert_timezone.offset` | off | RetainAll | +1.9869 | 0.1143 | 246.0 | 0.0 |
| `convert_timezone.offset` | off | RetainPartial | +11.5220 | 0.6665 | 123.0 | 0.0 |
| `convert_timezone.offset` | off | ScatterIndices | +0.6550 | 0.0539 | 123.0 | 0.0 |
| `convert_timezone.offset` | off | ScatterTake | +4.0440 | 0.2067 | 123.0 | 0.0 |
| `convert_timezone.offset` | off | SecondLambda | +0.6080 | 0.0380 | 123.0 | 0.0 |
| `convert_timezone.offset` | off | Select | +16.1625 | 0.9412 | 123.0 | 0.0 |
| `convert_timezone.offset` | off | ThirdLambda | +1.3386 | 0.0758 | 123.0 | 0.0 |
| `convert_timezone.offset` | on | CaptureTake | +1.0702 | 0.0362 | 123.0 | 0.0 |
| `convert_timezone.offset` | on | CompactValues | +10.1824 | 0.3503 | 123.0 | 0.0 |
| `convert_timezone.offset` | on | CopyIndices | +0.4886 | 0.0188 | 369.0 | 0.0 |
| `convert_timezone.offset` | on | FirstLambda | +0.5347 | 0.0208 | 123.0 | 0.0 |
| `convert_timezone.offset` | on | RetainAll | +1.9884 | 0.0662 | 246.0 | 0.0 |
| `convert_timezone.offset` | on | RetainPartial | +11.5378 | 0.3963 | 123.0 | 0.0 |
| `convert_timezone.offset` | on | ScatterIndices | +0.6554 | 0.0249 | 123.0 | 0.0 |
| `convert_timezone.offset` | on | ScatterTake | +4.0505 | 0.1450 | 123.0 | 0.0 |
| `convert_timezone.offset` | on | SecondLambda | +0.6103 | 0.0216 | 123.0 | 0.0 |
| `convert_timezone.offset` | on | Select | +16.1949 | 0.5637 | 123.0 | 0.0 |
| `convert_timezone.offset` | on | ThirdLambda | +1.3429 | 0.0508 | 123.0 | 0.0 |
| `from_utc_timestamp` | off | Convert | +0.5054 | 0.0367 | 123.0 | 0.0 |
| `from_utc_timestamp` | off | InputMicros | +0.0220 | 0.0096 | 123.0 | 0.0 |
| `from_utc_timestamp` | off | Kernel | +0.4568 | 0.0333 | 123.0 | 0.0 |
| `from_utc_timestamp` | off | OutputGuard | +0.3605 | 0.0175 | 123.0 | 0.0 |
| `from_utc_timestamp` | off | ParseZone | +0.0074 | 0.0005 | 246.0 | 0.0 |
| `from_utc_timestamp` | off | Singleton | +0.0029 | 0.0002 | 123.0 | 0.0 |
| `from_utc_timestamp` | on | Convert | +0.5062 | 0.0070 | 123.0 | 0.0 |
| `from_utc_timestamp` | on | InputMicros | +0.0221 | 0.0014 | 123.0 | 0.0 |
| `from_utc_timestamp` | on | Kernel | +0.4576 | 0.0063 | 123.0 | 0.0 |
| `from_utc_timestamp` | on | OutputGuard | +0.3608 | 0.0046 | 123.0 | 0.0 |
| `from_utc_timestamp` | on | ParseZone | +0.0074 | 0.0003 | 246.0 | 0.0 |
| `from_utc_timestamp` | on | Singleton | +0.0028 | 0.0002 | 123.0 | 0.0 |
| `from_utc_timestamp.los_angeles` | off | Convert | +1.3862 | 0.0398 | 123.0 | 0.0 |
| `from_utc_timestamp.los_angeles` | off | InputMicros | +0.0226 | 0.0013 | 123.0 | 0.0 |
| `from_utc_timestamp.los_angeles` | off | Kernel | +1.3361 | 0.0394 | 123.0 | 0.0 |
| `from_utc_timestamp.los_angeles` | off | OutputGuard | +0.3601 | 0.0054 | 123.0 | 0.0 |
| `from_utc_timestamp.los_angeles` | off | ParseZone | +0.0089 | 0.0005 | 246.0 | 0.0 |
| `from_utc_timestamp.los_angeles` | off | RegionAdd | +0.1156 | 0.0190 | 123.0 | 0.0 |
| `from_utc_timestamp.los_angeles` | off | RegionGuard | +0.7062 | 0.0109 | 123.0 | 0.0 |
| `from_utc_timestamp.los_angeles` | off | RegionLookup | +0.0029 | 0.0009 | 123.0 | 0.0 |
| `from_utc_timestamp.los_angeles` | off | Singleton | +0.8540 | 0.0286 | 123.0 | 0.0 |
| `from_utc_timestamp.los_angeles` | on | Convert | +1.3822 | 0.0401 | 123.0 | 0.0 |
| `from_utc_timestamp.los_angeles` | on | InputMicros | +0.0227 | 0.0011 | 123.0 | 0.0 |
| `from_utc_timestamp.los_angeles` | on | Kernel | +1.3290 | 0.0395 | 123.0 | 0.0 |
| `from_utc_timestamp.los_angeles` | on | OutputGuard | +0.3603 | 0.0089 | 123.0 | 0.0 |
| `from_utc_timestamp.los_angeles` | on | ParseZone | +0.0089 | 0.0003 | 246.0 | 0.0 |
| `from_utc_timestamp.los_angeles` | on | RegionAdd | +0.1165 | 0.0277 | 123.0 | 0.0 |
| `from_utc_timestamp.los_angeles` | on | RegionGuard | +0.7057 | 0.0162 | 123.0 | 0.0 |
| `from_utc_timestamp.los_angeles` | on | RegionLookup | +0.0029 | 0.0004 | 123.0 | 0.0 |
| `from_utc_timestamp.los_angeles` | on | Singleton | +0.8518 | 0.0285 | 123.0 | 0.0 |
| `from_utc_timestamp.offset` | off | Convert | +1.0591 | 0.1650 | 123.0 | 0.0 |
| `from_utc_timestamp.offset` | off | FixedAdd | +0.1099 | 0.1016 | 123.0 | 0.0 |
| `from_utc_timestamp.offset` | off | FixedGuard | +0.4029 | 0.0116 | 123.0 | 0.0 |
| `from_utc_timestamp.offset` | off | InputMicros | +0.0224 | 0.0019 | 123.0 | 0.0 |
| `from_utc_timestamp.offset` | off | Kernel | +1.0071 | 0.1637 | 123.0 | 0.0 |
| `from_utc_timestamp.offset` | off | OutputGuard | +0.3601 | 0.0093 | 123.0 | 0.0 |
| `from_utc_timestamp.offset` | off | ParseZone | +0.0109 | 0.0005 | 246.0 | 0.0 |
| `from_utc_timestamp.offset` | off | Singleton | +0.5233 | 0.1114 | 123.0 | 0.0 |
| `from_utc_timestamp.offset` | on | Convert | +1.0526 | 0.0272 | 123.0 | 0.0 |
| `from_utc_timestamp.offset` | on | FixedAdd | +0.1128 | 0.0106 | 123.0 | 0.0 |
| `from_utc_timestamp.offset` | on | FixedGuard | +0.4015 | 0.0063 | 123.0 | 0.0 |
| `from_utc_timestamp.offset` | on | InputMicros | +0.0225 | 0.0010 | 123.0 | 0.0 |
| `from_utc_timestamp.offset` | on | Kernel | +1.0006 | 0.0267 | 123.0 | 0.0 |
| `from_utc_timestamp.offset` | on | OutputGuard | +0.3601 | 0.0057 | 123.0 | 0.0 |
| `from_utc_timestamp.offset` | on | ParseZone | +0.0109 | 0.0002 | 246.0 | 0.0 |
| `from_utc_timestamp.offset` | on | Singleton | +0.5208 | 0.0170 | 123.0 | 0.0 |
| `to_utc_timestamp` | off | Convert | +0.5079 | 0.0279 | 123.0 | 0.0 |
| `to_utc_timestamp` | off | InputMicros | +0.0221 | 0.0012 | 123.0 | 0.0 |
| `to_utc_timestamp` | off | Kernel | +0.4587 | 0.0246 | 123.0 | 0.0 |
| `to_utc_timestamp` | off | OutputGuard | +0.3619 | 0.0184 | 123.0 | 0.0 |
| `to_utc_timestamp` | off | ParseZone | +0.0076 | 0.0006 | 246.0 | 0.0 |
| `to_utc_timestamp` | off | Singleton | +0.0028 | 0.0002 | 123.0 | 0.0 |
| `to_utc_timestamp` | on | Convert | +0.5073 | 0.0044 | 123.0 | 0.0 |
| `to_utc_timestamp` | on | InputMicros | +0.0218 | 0.0009 | 123.0 | 0.0 |
| `to_utc_timestamp` | on | Kernel | +0.4586 | 0.0037 | 123.0 | 0.0 |
| `to_utc_timestamp` | on | OutputGuard | +0.3612 | 0.0031 | 123.0 | 0.0 |
| `to_utc_timestamp` | on | ParseZone | +0.0074 | 0.0003 | 246.0 | 0.0 |
| `to_utc_timestamp` | on | Singleton | +0.0028 | 0.0002 | 123.0 | 0.0 |
| `to_utc_timestamp.los_angeles` | off | Convert | +1.3791 | 0.0190 | 123.0 | 0.0 |
| `to_utc_timestamp.los_angeles` | off | InputMicros | +0.0228 | 0.0014 | 123.0 | 0.0 |
| `to_utc_timestamp.los_angeles` | off | Kernel | +1.3276 | 0.0182 | 123.0 | 0.0 |
| `to_utc_timestamp.los_angeles` | off | OutputGuard | +0.3598 | 0.0014 | 123.0 | 0.0 |
| `to_utc_timestamp.los_angeles` | off | ParseZone | +0.0099 | 0.0005 | 246.0 | 0.0 |
| `to_utc_timestamp.los_angeles` | off | RegionAdd | +0.1127 | 0.0095 | 123.0 | 0.0 |
| `to_utc_timestamp.los_angeles` | off | RegionGuard | +0.7056 | 0.0038 | 123.0 | 0.0 |
| `to_utc_timestamp.los_angeles` | off | RegionLookup | +0.0028 | 0.0004 | 123.0 | 0.0 |
| `to_utc_timestamp.los_angeles` | off | Singleton | +0.8470 | 0.0156 | 123.0 | 0.0 |
| `to_utc_timestamp.los_angeles` | on | Convert | +1.3807 | 0.1002 | 123.0 | 0.0 |
| `to_utc_timestamp.los_angeles` | on | InputMicros | +0.0225 | 0.0013 | 123.0 | 0.0 |
| `to_utc_timestamp.los_angeles` | on | Kernel | +1.3285 | 0.1017 | 123.0 | 0.0 |
| `to_utc_timestamp.los_angeles` | on | OutputGuard | +0.3598 | 0.0127 | 123.0 | 0.0 |
| `to_utc_timestamp.los_angeles` | on | ParseZone | +0.0098 | 0.0004 | 246.0 | 0.0 |
| `to_utc_timestamp.los_angeles` | on | RegionAdd | +0.1134 | 0.1058 | 123.0 | 0.0 |
| `to_utc_timestamp.los_angeles` | on | RegionGuard | +0.7052 | 0.0110 | 123.0 | 0.0 |
| `to_utc_timestamp.los_angeles` | on | RegionLookup | +0.0029 | 0.0007 | 123.0 | 0.0 |
| `to_utc_timestamp.los_angeles` | on | Singleton | +0.8500 | 0.1129 | 123.0 | 0.0 |
| `to_utc_timestamp.offset` | off | Convert | +1.0570 | 0.0211 | 123.0 | 0.0 |
| `to_utc_timestamp.offset` | off | FixedAdd | +0.1094 | 0.0194 | 123.0 | 0.0 |
| `to_utc_timestamp.offset` | off | FixedGuard | +0.4056 | 0.0104 | 123.0 | 0.0 |
| `to_utc_timestamp.offset` | off | InputMicros | +0.0226 | 0.0015 | 123.0 | 0.0 |
| `to_utc_timestamp.offset` | off | Kernel | +1.0036 | 0.0202 | 123.0 | 0.0 |
| `to_utc_timestamp.offset` | off | OutputGuard | +0.3595 | 0.0061 | 123.0 | 0.0 |
| `to_utc_timestamp.offset` | off | ParseZone | +0.0115 | 0.0006 | 246.0 | 0.0 |
| `to_utc_timestamp.offset` | off | Singleton | +0.5240 | 0.0203 | 123.0 | 0.0 |
| `to_utc_timestamp.offset` | on | Convert | +1.0579 | 0.0514 | 123.0 | 0.0 |
| `to_utc_timestamp.offset` | on | FixedAdd | +0.1077 | 0.0126 | 123.0 | 0.0 |
| `to_utc_timestamp.offset` | on | FixedGuard | +0.4054 | 0.0146 | 123.0 | 0.0 |
| `to_utc_timestamp.offset` | on | InputMicros | +0.0225 | 0.0013 | 123.0 | 0.0 |
| `to_utc_timestamp.offset` | on | Kernel | +1.0051 | 0.0491 | 123.0 | 0.0 |
| `to_utc_timestamp.offset` | on | OutputGuard | +0.3603 | 0.0129 | 123.0 | 0.0 |
| `to_utc_timestamp.offset` | on | ParseZone | +0.0115 | 0.0006 | 246.0 | 0.0 |
| `to_utc_timestamp.offset` | on | Singleton | +0.5237 | 0.0311 | 123.0 | 0.0 |

The clocks are inclusive. For example, Select includes the three lambda evaluations and their retention steps. CompactValues runs inside RetainPartial. CaptureTake runs only for a captured array. ScatterTake includes construction of the Arrow index array. For Los Angeles, RegionLookup covers the span lookup alone. The full Region phase also includes finding the probe, resolving the offset and checking or adding it. EmptyBatch estimates a single empty projection clock. The instrumented timings do not partition ordinary elapsed time.

[Ordinary and observed timings](second-round-1409-timezone-elapsed.csv), [paired comparisons](second-round-1409-timezone-gaps.csv) and [all clock readings](second-round-1409-timezone-phases.csv).
[Full-result checks and executed plans](second-round-1409-timezone-proof.json.gz), [session and power record](second-round-1409-timezone-session.json.gz) and [compressed raw samples](second-round-1409-timezone-samples.jsonl.gz).

## Registered causes

1. For a nonidentity pair of valid literal zones, the classic converter removes the NULL timestamps, gathers three arrays, and scatters the result back into the original positions. CompactValues alone costs 10.1690 to 10.4129 ns/row and Scatter costs 4.6819 to 4.7152 across the four named-zone and offset cells. Try retaining the full nullable timestamp array for these literal pairs. Keep both dynamic zone evaluation and invalid literals on the existing path, including suppression of errors on NULL rows. This trial concerns row selection. The first round optimized conversion after selection.
2. The fixed-offset shifts certify the stored input values before adding the offset. The separate output tag walks those values again. The input check costs 0.4015 to 0.4056 ns/row and the output check costs 0.3595 to 0.3619 across the shift shapes. Try carrying the resulting bounds guarantee to UTC tagging for eligible singleton shifts. The current Los Angeles span check visits only valid rows. Reuse a guarantee there only when it covers the actual output or preserves the existing handling of masked payloads. An equal-UTC shift does not establish an input bound. Keep its output range check. This trial concerns a repeated scan introduced by the combination of the existing fast paths.
3. For an NTZ microsecond array the input routine dispatches through the general Arrow cast to Int64 and then downcasts. Its only operation on this type is to reinterpret the same values and validity. InputMicros costs 0.0218 to 0.0260 ns/row across the observed calls, with bounds of 0.0009 to 0.0096. Try borrowing the typed microsecond buffers directly in this routine. Keep the existing conversion for other time units. The first round changed the output tag and the shift addition.
4. The UTC array arm in SparkTimestampToNtz reparses its validated session zone on every batch before it checks the literal UTC name. This parse costs 0.0028 to 0.0051 ns/row for CONVERT_TIMEZONE, with bounds of 0.0004 to 0.0014. Try moving the exact UTC array check ahead of that parse. Preserve the same existing buffer retag and every scalar and non-UTC path. The first round introduced buffer sharing. It did not move this parse.

These are three trials for CONVERT_TIMEZONE (1, 3 and 4) and two for each shift (2 and 3). No first-round held branch is resubmitted. Each candidate has its own result proof and paired ordinary-release gate. Other resolved phases include required argument evaluation, result metadata and calendar checks. Their inclusive times do not isolate another removable operation.
