# Second-round SF1 DATE results

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB. Apple Silicon, native macOS 26.7.3 (25G342).

The #1695 inventory assigned both ANSI configurations of date_fallback to #1389. The statement reads 6,001,215 rows. All timed configurations passed the complete frozen SF1 result comparison.

## Apple Silicon, native macOS - milliseconds per statement

| ANSI | Initial Spark | Initial native | Initial paired gap | Initial floor | Selected Spark | Selected native | Selected paired gap | Selected floor | Decision |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | --- |
| off | 342.657 | 324.901 | 16.205 | 13.127 | 303.392 | 323.417 | -20.026 | 5.469 | faster |
| on | 340.950 | 324.901 | 14.390 | 13.127 | 303.193 | 323.417 | -20.646 | 5.469 | faster |

The initial gaps come from [the attribution](second-round-1389-date-fallback.md). The [full table](second-round-1389-owner.csv) records the selected release and the A/A floor of its own comparison.

## Disposition

- repeated-date. Merged #1788 at `5edfc7e18842de9b25f8f5fd9fdadf769d91b2af`. [Pair and raw samples](https://github.com/mag1cfrog/delta-arrow-reader/pull/1787).

Both ANSI modes reached the native floor or ran faster. Under #1560 the function is finished on this Mac. The remaining attributed changes were not pursued: output-validity, date-epoch.
