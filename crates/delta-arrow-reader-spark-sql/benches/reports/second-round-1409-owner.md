# Second-round results for the 26 time and date rows

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB. Apple Silicon, native macOS 26.7.3 (25G342).

The inventory assigns eight group B date and time rows, six group A UTC rows and twelve group C zone rows to #1409. The group C statements have no native equivalent. Each row below links its selected ordinary release to the PR that measured it. When a candidate was held, the staging arm supplies the result.

## Apple Silicon, native macOS

| Function | ANSI | Comparison | Initial gap | Selected Spark | Selected reference | Selected gap | Floor | Status | Session |
| --- | --- | --- | ---: | ---: | ---: | ---: | ---: | --- | --- |
| conversion.date | off | native increment | 3.6089 | 16.4585 | 12.8496 | 3.6611 | 0.1816 | slower | [#1740](https://github.com/mag1cfrog/delta-arrow-reader/pull/1740) |
| conversion.date | on | native increment | 3.5868 | 16.4391 | 12.8496 | 3.6631 | 0.1816 | slower | [#1740](https://github.com/mag1cfrog/delta-arrow-reader/pull/1740) |
| conversion.time | off | native increment | 4.3299 | 7.6937 | 7.8202 | -0.1441 | 0.2894 | not resolvable on Apple Silicon | [#1773](https://github.com/mag1cfrog/delta-arrow-reader/pull/1773) |
| conversion.time | on | native increment | 4.3059 | 7.6865 | 7.8202 | -0.1400 | 0.2894 | not resolvable on Apple Silicon | [#1773](https://github.com/mag1cfrog/delta-arrow-reader/pull/1773) |
| datetime.convert_timezone | off | native increment | 0.0802 | 0.1587 | 0.0742 | 0.0846 | 0.0017 | slower | [#1773](https://github.com/mag1cfrog/delta-arrow-reader/pull/1773) |
| datetime.convert_timezone | on | native increment | 0.0817 | 0.1592 | 0.0742 | 0.0844 | 0.0017 | slower | [#1773](https://github.com/mag1cfrog/delta-arrow-reader/pull/1773) |
| datetime.from_utc_timestamp | off | native increment | 0.5229 | 0.5780 | 0.0471 | 0.5313 | 0.0024 | slower | [#1773](https://github.com/mag1cfrog/delta-arrow-reader/pull/1773) |
| datetime.from_utc_timestamp | on | native increment | 0.5218 | 0.5777 | 0.0471 | 0.5314 | 0.0024 | slower | [#1773](https://github.com/mag1cfrog/delta-arrow-reader/pull/1773) |
| datetime.to_date | off | native increment | 3.6528 | 16.4357 | 12.8710 | 3.6072 | 0.0776 | slower | [#1740](https://github.com/mag1cfrog/delta-arrow-reader/pull/1740) |
| datetime.to_date | on | native increment | 3.7105 | 16.4556 | 12.8710 | 3.5959 | 0.0776 | slower | [#1740](https://github.com/mag1cfrog/delta-arrow-reader/pull/1740) |
| datetime.to_utc_timestamp | off | native increment | 0.5230 | 0.5806 | 0.0473 | 0.5342 | 0.0081 | slower | [#1773](https://github.com/mag1cfrog/delta-arrow-reader/pull/1773) |
| datetime.to_utc_timestamp | on | native increment | 0.5228 | 0.5791 | 0.0473 | 0.5328 | 0.0081 | slower | [#1773](https://github.com/mag1cfrog/delta-arrow-reader/pull/1773) |
| datetime.try_to_date | off | native increment | 3.3708 | 16.4395 | 13.3379 | 3.0624 | 0.1894 | slower | [#1740](https://github.com/mag1cfrog/delta-arrow-reader/pull/1740) |
| datetime.try_to_date | on | native increment | 3.2920 | 16.4217 | 13.3379 | 3.1410 | 0.1894 | slower | [#1740](https://github.com/mag1cfrog/delta-arrow-reader/pull/1740) |
| datetime.convert_timezone.los_angeles | off | projection | 22.0018 | 3.7797 | 0.1346 | 3.7797 | 0.1036 | slower | [#1773](https://github.com/mag1cfrog/delta-arrow-reader/pull/1773) |
| datetime.convert_timezone.los_angeles | on | projection | 22.0684 | 3.7793 | 0.1341 | 3.7793 | 0.0229 | slower | [#1773](https://github.com/mag1cfrog/delta-arrow-reader/pull/1773) |
| datetime.convert_timezone.offset | off | projection | 21.5127 | 3.2995 | 0.1354 | 3.2995 | 0.0199 | slower | [#1773](https://github.com/mag1cfrog/delta-arrow-reader/pull/1773) |
| datetime.convert_timezone.offset | on | projection | 21.5721 | 3.2928 | 0.1353 | 3.2928 | 0.1263 | slower | [#1773](https://github.com/mag1cfrog/delta-arrow-reader/pull/1773) |
| datetime.from_utc_timestamp.los_angeles | off | projection | 1.4361 | 1.1293 | 0.1341 | 1.1293 | 0.0812 | slower | [#1773](https://github.com/mag1cfrog/delta-arrow-reader/pull/1773) |
| datetime.from_utc_timestamp.los_angeles | on | projection | 1.4402 | 1.1264 | 0.1364 | 1.1264 | 0.0494 | slower | [#1773](https://github.com/mag1cfrog/delta-arrow-reader/pull/1773) |
| datetime.from_utc_timestamp.offset | off | projection | 1.1398 | 0.7608 | 0.1340 | 0.7608 | 0.0264 | slower | [#1773](https://github.com/mag1cfrog/delta-arrow-reader/pull/1773) |
| datetime.from_utc_timestamp.offset | on | projection | 1.1386 | 0.7629 | 0.1340 | 0.7629 | 0.0304 | slower | [#1773](https://github.com/mag1cfrog/delta-arrow-reader/pull/1773) |
| datetime.to_utc_timestamp.los_angeles | off | projection | 1.4496 | 1.1318 | 0.1363 | 1.1318 | 0.1460 | slower | [#1773](https://github.com/mag1cfrog/delta-arrow-reader/pull/1773) |
| datetime.to_utc_timestamp.los_angeles | on | projection | 1.4442 | 1.1302 | 0.1349 | 1.1302 | 0.0641 | slower | [#1773](https://github.com/mag1cfrog/delta-arrow-reader/pull/1773) |
| datetime.to_utc_timestamp.offset | off | projection | 1.1279 | 0.7624 | 0.1343 | 0.7624 | 0.0479 | slower | [#1773](https://github.com/mag1cfrog/delta-arrow-reader/pull/1773) |
| datetime.to_utc_timestamp.offset | on | projection | 1.1401 | 0.7660 | 0.1374 | 0.7660 | 0.0590 | slower | [#1773](https://github.com/mag1cfrog/delta-arrow-reader/pull/1773) |

All values are ns per input row. For native comparisons both values subtract their matching projection. Spark-only rows show the Spark increment and the measured projection cost. Their gap is the increment itself. For those rows the floor is the greater of the projection and incremental A/A floors. The [full table](second-round-1409-owner.csv) records the selected arm, initial floor and product PRs for each target.

## Changes and retained branches

- clock-fields. Merged in [#1739](https://github.com/mag1cfrog/delta-arrow-reader/pull/1739) at `1fe3c39dd7072a17e1eb6d5028cf981a61705a4f`. [Measurement and samples](https://github.com/mag1cfrog/delta-arrow-reader/pull/1738).
- date-month. Held `perf/1409-utf8-date-month` at `a0904f767b493d9931500e0ab6e95929315e544e`. [Measurement, reason and samples](https://github.com/mag1cfrog/delta-arrow-reader/pull/1740).
- literal-timestamp-rows. Merged in [#1769](https://github.com/mag1cfrog/delta-arrow-reader/pull/1769) at `87b88f6a3a0078a1ad343dff0333bccc365c7d9e`. [Measurement and samples](https://github.com/mag1cfrog/delta-arrow-reader/pull/1768).
- certified-output-range. Merged in [#1771](https://github.com/mag1cfrog/delta-arrow-reader/pull/1771) at `b5e8f22b916467eddd546f49a39e331e96a5fd76`. [Measurement and samples](https://github.com/mag1cfrog/delta-arrow-reader/pull/1770).
- microsecond-input-buffer. Held `perf/1409-microsecond-input-buffer` at `9cb6623b4e85f26783882c95f49fb535e39e904c`. [Measurement, reason and samples](https://github.com/mag1cfrog/delta-arrow-reader/pull/1772).
- utc-array-session-parse. Held `perf/1409-utc-array-session-parse` at `011b49e13bff890690a54849572c9b8fa8e6eb68`. [Measurement, reason and samples](https://github.com/mag1cfrog/delta-arrow-reader/pull/1773).

The group B attribution is in [#1737](https://github.com/mag1cfrog/delta-arrow-reader/pull/1737). The UTC and nonidentity attribution is in [#1767](https://github.com/mag1cfrog/delta-arrow-reader/pull/1767). #1409 remains open.
