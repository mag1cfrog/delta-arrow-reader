# SF1 string round on macOS (#1388)

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB, macOS 26.7.3 (25G342).

The [Mac baseline](macos-baseline-1560.csv) assigns eight cells
to #1388. Each is within its reference floor or faster. SUBSTRING
is within floor in ANSI off and faster in ANSI on. The
[maintainer scope](https://github.com/mag1cfrog/delta-arrow-reader/issues/1388#issuecomment-7154432381)
also requires the archived capacity-check comparison.

The exact summed-view hunk was replayed in #1651. The standalone
CONCAT gains of 1.878 ms in ANSI off and 2.412 ms in ANSI on
are within their paired floors of 4.014 and 2.567 ms. Both modes
of the combined query and both native controls are within their
paired floors. The branch stays held. The
[replay report and samples](strings-1388-macos-concat-archive.md)
are retained with the precommitted protocol and 1,944 samples.

The smaller native floor in this replay resolves standalone
CONCAT gaps of 4.109 and 4.201 ms in the staging arm. The old
Spark path checks each encoded view length and applies Spark
NULL propagation around the existing native builder. The replay
measures full completion time and changes the capacity check.
The retained gap stays open for Linux x86 confirmation.

Both releases match all 6,001,215 rows, executed types, output
partitions and source reads for each measured shape. The
formatting, strict Spark-package Clippy and full workspace
gates passed with 3,346 passing tests and 3 skipped tests on the
replay and on the exact retained product and test inputs.

## Apple Silicon, native macOS

All times are whole-query completion in ms. The gap is the
paired Spark-minus-native difference, followed by its native
A/A floor. The last readings use the staging arm of the held
replay. SUBSTRING and UPPER retain their baseline readings.

| Statement | ANSI | Baseline Spark / native | Baseline gap / floor | Last Spark / native | Last gap / floor | Mac status |
| --- | --- | ---: | ---: | ---: | ---: | --- |
| CONCAT | Off | 408.554 / 396.851 | +14.409 / 14.542 | 156.423 / 152.568 | +4.109 / 2.282 | Open gap |
| CONCAT | On | 409.854 / 400.254 | +7.401 / 26.442 | 156.546 / 152.568 | +4.201 / 2.282 | Open gap |
| Combined strings | Off | 1027.155 / 1096.460 | -65.264 / 128.733 | 366.349 / 376.291 | -10.509 / 4.083 | Faster |
| Combined strings | On | 1030.548 / 1086.320 | -40.236 / 82.390 | 366.219 / 376.291 | -10.416 / 4.083 | Faster |
| SUBSTRING | Off | 433.906 / 502.190 | -70.097 / 85.577 | - / - | - / - | Not resolvable on Apple Silicon |
| SUBSTRING | On | 438.587 / 510.190 | -60.122 / 34.162 | - / - | - / - | Faster |
| UPPER | Off | 592.980 / 603.388 | -7.272 / 104.318 | - / - | - / - | Not resolvable on Apple Silicon |
| UPPER | On | 607.601 / 593.145 | +4.166 / 113.590 | - / - | - / - | Not resolvable on Apple Silicon |
