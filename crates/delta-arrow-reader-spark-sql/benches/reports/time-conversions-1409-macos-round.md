# Time conversion performance round on macOS (#1409)

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB, macOS 26.7.3 (25G342).

The literal UTC shifts use direct UTC tagging for in-range microseconds.
UTC-session CONVERT_TIMEZONE shares the NTZ array's values and validity
bitmap. The three Los Angeles statements reuse one offset when their
batch fits a certified transition span. The #1513 Spark 4.2.0 values,
NULLs, errors and executed types pass in both ANSI modes.

The original named causes were measured in the
[literal profile](time-conversions-1409-macos-literal-profile.md) and the
[calendar profile](time-conversions-1409-macos-calendar-profile.md). The three named
correction costs were handled separately. The strict UTC cast has a
guarded direct path. The projection trial has a smaller ordinary
result but its changes of -1.500 to -0.633 ns per row were within
floors of 2.430 to 5.057 ns. That trial is
[recorded on staging](time-conversions-1409-macos-calendar-projection.md) and retained
as `perf/1409-macos-calendar-projection` at `df2dd8aa`.

The [fixed-offset change](time-conversions-1409-macos-fixed-collection.md)
merged in #1615. For batches inside the existing
calendar margin it applies a direct infallible addition. The
final staging values below are the candidate arm of that session.

## Apple Silicon, native macOS paired changes

Times are ns per input row above projection. Each row is a comparison
from the same session. The floor comes from the two staging A/A arms
in that session. Each linked report has the controls and raw samples.

| Statement | ANSI | Staging | Candidate | Paired change | Floor | PR |
| --- | --- | ---: | ---: | ---: | ---: | --- |
| `to_utc_timestamp` | off | 19.826 | 0.569 | -19.255 | 0.526 | [#1609](https://github.com/mag1cfrog/delta-arrow-reader/pull/1609) |
| `to_utc_timestamp` | on | 19.793 | 0.569 | -19.223 | 0.563 | [#1609](https://github.com/mag1cfrog/delta-arrow-reader/pull/1609) |
| `from_utc_timestamp` | off | 19.974 | 0.568 | -19.405 | 0.771 | [#1609](https://github.com/mag1cfrog/delta-arrow-reader/pull/1609) |
| `from_utc_timestamp` | on | 19.751 | 0.570 | -19.184 | 0.446 | [#1609](https://github.com/mag1cfrog/delta-arrow-reader/pull/1609) |
| `from_utc_timestamp.los_angeles` | off | 93.691 | 68.185 | -25.192 | 1.376 | [#1609](https://github.com/mag1cfrog/delta-arrow-reader/pull/1609) |
| `from_utc_timestamp.los_angeles` | on | 92.448 | 67.294 | -25.258 | 2.306 | [#1609](https://github.com/mag1cfrog/delta-arrow-reader/pull/1609) |
| `to_utc_timestamp.los_angeles` | off | 90.260 | 71.008 | -19.180 | 1.887 | [#1609](https://github.com/mag1cfrog/delta-arrow-reader/pull/1609) |
| `to_utc_timestamp.los_angeles` | on | 90.215 | 70.202 | -19.711 | 1.397 | [#1609](https://github.com/mag1cfrog/delta-arrow-reader/pull/1609) |
| `to_utc_timestamp.offset` | off | 28.358 | 5.166 | -23.173 | 0.076 | [#1609](https://github.com/mag1cfrog/delta-arrow-reader/pull/1609) |
| `to_utc_timestamp.offset` | on | 28.383 | 5.167 | -23.213 | 0.149 | [#1609](https://github.com/mag1cfrog/delta-arrow-reader/pull/1609) |
| `from_utc_timestamp.offset` | off | 23.797 | 5.164 | -18.634 | 0.656 | [#1609](https://github.com/mag1cfrog/delta-arrow-reader/pull/1609) |
| `from_utc_timestamp.offset` | on | 23.842 | 5.163 | -18.671 | 0.148 | [#1609](https://github.com/mag1cfrog/delta-arrow-reader/pull/1609) |
| `convert_timezone` | off | 36.289 | 0.152 | -36.141 | 1.951 | [#1610](https://github.com/mag1cfrog/delta-arrow-reader/pull/1610) |
| `convert_timezone` | on | 36.132 | 0.152 | -35.977 | 0.576 | [#1610](https://github.com/mag1cfrog/delta-arrow-reader/pull/1610) |
| `convert_timezone.los_angeles` | off | 144.812 | 108.677 | -35.295 | 2.258 | [#1610](https://github.com/mag1cfrog/delta-arrow-reader/pull/1610) |
| `convert_timezone.los_angeles` | on | 144.939 | 108.483 | -35.745 | 2.835 | [#1610](https://github.com/mag1cfrog/delta-arrow-reader/pull/1610) |
| `convert_timezone.offset` | off | 61.581 | 24.316 | -37.222 | 1.198 | [#1610](https://github.com/mag1cfrog/delta-arrow-reader/pull/1610) |
| `convert_timezone.offset` | on | 61.091 | 24.335 | -36.731 | 0.755 | [#1610](https://github.com/mag1cfrog/delta-arrow-reader/pull/1610) |
| `convert_timezone.los_angeles` | off | 109.386 | 22.000 | -87.328 | 1.999 | [#1614](https://github.com/mag1cfrog/delta-arrow-reader/pull/1614) |
| `convert_timezone.los_angeles` | on | 110.276 | 22.022 | -88.092 | 5.157 | [#1614](https://github.com/mag1cfrog/delta-arrow-reader/pull/1614) |
| `to_utc_timestamp.los_angeles` | off | 71.175 | 1.436 | -69.734 | 1.478 | [#1614](https://github.com/mag1cfrog/delta-arrow-reader/pull/1614) |
| `to_utc_timestamp.los_angeles` | on | 71.173 | 1.439 | -69.743 | 1.473 | [#1614](https://github.com/mag1cfrog/delta-arrow-reader/pull/1614) |
| `from_utc_timestamp.los_angeles` | off | 67.729 | 1.434 | -66.296 | 0.973 | [#1614](https://github.com/mag1cfrog/delta-arrow-reader/pull/1614) |
| `from_utc_timestamp.los_angeles` | on | 68.024 | 1.437 | -66.588 | 1.316 | [#1614](https://github.com/mag1cfrog/delta-arrow-reader/pull/1614) |
| `convert_timezone.offset` | off | 24.341 | 21.520 | -2.815 | 0.733 | [#1615](https://github.com/mag1cfrog/delta-arrow-reader/pull/1615) |
| `convert_timezone.offset` | on | 24.356 | 21.539 | -2.806 | 0.725 | [#1615](https://github.com/mag1cfrog/delta-arrow-reader/pull/1615) |
| `to_utc_timestamp.offset` | off | 5.168 | 1.128 | -4.040 | 0.154 | [#1615](https://github.com/mag1cfrog/delta-arrow-reader/pull/1615) |
| `to_utc_timestamp.offset` | on | 5.159 | 1.138 | -4.032 | 0.181 | [#1615](https://github.com/mag1cfrog/delta-arrow-reader/pull/1615) |
| `from_utc_timestamp.offset` | off | 5.158 | 1.145 | -4.032 | 0.161 | [#1615](https://github.com/mag1cfrog/delta-arrow-reader/pull/1615) |
| `from_utc_timestamp.offset` | on | 5.161 | 1.129 | -4.028 | 0.163 | [#1615](https://github.com/mag1cfrog/delta-arrow-reader/pull/1615) |

## Apple Silicon, native macOS remaining literal gaps

These values use the final staging product arm and its same-session
native reference. The gap is the median block-aligned Spark minus
native difference.

| Statement | ANSI | Spark | Native | Gap | Native floor | Result |
| --- | --- | ---: | ---: | ---: | ---: | --- |
| `convert_timezone` | off | 0.155 | 0.074 | +0.081 | 0.004 | slower |
| `convert_timezone` | on | 0.155 | 0.074 | +0.081 | 0.004 | slower |
| `to_utc_timestamp` | off | 0.570 | 0.048 | +0.521 | 0.005 | slower |
| `to_utc_timestamp` | on | 0.570 | 0.048 | +0.522 | 0.005 | slower |
| `from_utc_timestamp` | off | 0.578 | 0.049 | +0.529 | 0.002 | slower |
| `from_utc_timestamp` | on | 0.569 | 0.049 | +0.521 | 0.002 | slower |

## Apple Silicon, native macOS named and fixed-offset costs

The six statements here use Spark staging. They have no native
equivalent in the committed #1409 harness. The same-session costs are
ns per input row above projection.

| Statement | ANSI | Final staging |
| --- | --- | ---: |
| `convert_timezone.offset` | off | 21.520 |
| `convert_timezone.offset` | on | 21.539 |
| `to_utc_timestamp.offset` | off | 1.128 |
| `to_utc_timestamp.offset` | on | 1.138 |
| `from_utc_timestamp.offset` | off | 1.145 |
| `from_utc_timestamp.offset` | on | 1.129 |
| `convert_timezone.los_angeles` | off | 22.039 |
| `convert_timezone.los_angeles` | on | 22.040 |
| `to_utc_timestamp.los_angeles` | off | 1.435 |
| `to_utc_timestamp.los_angeles` | on | 1.437 |
| `from_utc_timestamp.los_angeles` | off | 1.439 |
| `from_utc_timestamp.los_angeles` | on | 1.438 |

## Apple Silicon, native macOS other baseline cases

The [#1560 baseline](macos-baseline-1560.csv) placed these cells within
their own floors. TIME's 4.333 and 4.446 ns positive differences are
not resolvable on Apple Silicon. The other entries keep their baseline
judgment.

| Statement | ANSI | Spark | Native | Gap | Floor |
| --- | --- | ---: | ---: | ---: | ---: |
| `time` | off | 12.198 | 7.936 | 4.333 | 10.325 |
| `time` | on | 12.320 | 7.936 | 4.446 | 10.325 |
| `from_unixtime` | off | 124.065 | 207.971 | -86.226 | 290.808 |
| `from_unixtime` | on | 123.973 | 207.971 | -86.009 | 290.808 |
| `make_time` | off | 2.492 | 2.942 | -0.448 | 14.925 |
| `make_time` | on | 2.478 | 2.942 | -0.466 | 14.925 |
| `to_time` | off | 12.191 | 68.176 | -55.807 | 118.601 |
| `to_time` | on | 12.289 | 68.176 | -55.979 | 118.601 |
| `to_unix_timestamp` | off | 12.859 | 22.895 | -10.129 | 37.554 |
| `to_unix_timestamp` | on | 12.839 | 22.895 | -9.914 | 37.554 |
| `try_to_time` | off | 12.209 | 68.874 | -56.696 | 83.831 |
| `try_to_time` | on | 12.235 | 68.874 | -56.717 | 83.831 |
| `unix_timestamp` | off | 12.765 | 22.899 | -10.134 | 42.727 |
| `unix_timestamp` | on | 12.743 | 22.899 | -10.189 | 42.727 |

## Confirmation

The literal native gaps and the held projection trial remain open.
The recorded Mac results and raw samples supply the cases for the
Linux x86 confirmation. This round leaves #1409 open.
