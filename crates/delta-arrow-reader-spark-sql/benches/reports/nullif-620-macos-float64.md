# DOUBLE NULLIF preparation on macOS (#620)

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB, macOS 26.7.3 (25G342).
Native arm64 Rust 1.96.0 release. Staging product `482672e6`, candidate
product `e61a6ca6`.

## Apple Silicon, native macOS

Hold `perf/620-macos-float64-nullif-preparation`. The candidate improves
both 8,192-row sparse two-column modes. Thirteen affected Spark cells
are slower beyond their floors. The candidate checks DOUBLE buffers for
values that require Spark normalization before using the native kernel.
Its check adds another pass over eligible values. The original normalized
comparison remains on staging.

| Cell | Mode | Staging | Candidate | Paired change | A/A floor |
| --- | --- | ---: | ---: | ---: | ---: |
| columns-sparse-8192 | spark-off | 0.231250 | 0.215458 | -0.016667 | 0.012583 |
| columns-sparse-8192 | spark-on | 0.231584 | 0.214958 | -0.015750 | 0.014729 |
| columns-sparse-262144 | spark-off | 0.162000 | 0.180666 | +0.018625 | 0.010729 |
| computed_right-half-262144 | spark-off | 0.207416 | 0.230416 | +0.022126 | 0.014438 |
| columns-half-262144 | spark-off | 0.160625 | 0.180709 | +0.020084 | 0.006000 |
| columns-half-262144 | spark-on | 0.160625 | 0.182709 | +0.020417 | 0.007437 |
| columns-none-262144 | spark-off | 0.157916 | 0.177584 | +0.019667 | 0.009584 |
| columns-none-262144 | spark-on | 0.157959 | 0.178375 | +0.020374 | 0.004313 |
| computed_right-none-8192 | spark-off | 0.294125 | 0.302625 | +0.008541 | 0.003438 |
| computed_right-half-8192 | spark-off | 0.299833 | 0.307209 | +0.007376 | 0.004542 |
| computed_right-half-8192 | spark-on | 0.300292 | 0.308292 | +0.007041 | 0.002792 |
| computed_right-sparse-8192 | spark-off | 0.300375 | 0.308959 | +0.006833 | 0.004729 |
| column_zero-none-262144 | spark-off | 0.090875 | 0.101709 | +0.011042 | 0.005979 |
| column_zero-half-262144 | spark-off | 0.089416 | 0.103875 | +0.013792 | 0.003812 |
| column_zero-half-262144 | spark-on | 0.089584 | 0.101708 | +0.011500 | 0.002250 |

Values are execution ms per 262,144 input rows. All 219 build-paired
decisions and both arms' gaps against native are in the
[full comparison](nullif-620-macos-float64-comparisons.json).

The sparse 8,192-row native column-versus-one cell moved from
0.077000 to 0.078875 ms, a paired +0.001667 ms against a
0.000958 ms floor. Both plans use the same projection and native
scalar kernel. The [layout proof](nullif-620-macos-float64-native-layout.json)
matches 26 routines with 16,521 normalized instructions, covering
stream collection, projection, scalar dispatch, comparison and
validity. It matches 63 rebased vtable records across eight state
types. This native flag is a build-layout shift under #1560.
The 13 affected Spark slowdowns decide the hold.

Both releases passed the typed 72-shape and BIGINT preflight.
Local formatting and strict Clippy passed. The full Spark workspace
passed 3,348 tests with three skipped across 249 test binaries.
The new differential test exercises both ANSI modes and compares to
the original normalized equality path with signed zero, NaN, NULL,
sliced and empty inputs.

The [protocol](nullif-620-macos-float64-protocol.md) was committed
before timing. The [compressed raw samples](nullif-620-macos-float64-samples.jsonl.gz)
retain 7,884 processes and 70,956 observations. The
[preflight](nullif-620-macos-float64-preflight.json) binds the release
executables and typed comparisons.
