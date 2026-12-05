# Second-round results for eight generator and encoding rows

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB. Apple Silicon, native macOS 26.7.3 (25G342).

The inventory assigns two group B rows and six group A rows to #1411. Each row compares Spark with its native statement. When a candidate was held, the staging arm supplies the selected cost.

## Apple Silicon, native macOS

| Statement | ANSI | Group | Initial gap | Selected Spark | Native | Selected gap | Floor | Result | Session |
| --- | --- | --- | ---: | ---: | ---: | ---: | ---: | --- | --- |
| generator.generator.inline | off | A | 0.4159 | 2.0970 | 1.6965 | 0.4080 | 0.0758 | slower | [#1782](https://github.com/mag1cfrog/delta-arrow-reader/pull/1782) |
| generator.generator.inline | on | A | 0.4150 | 2.1049 | 1.6965 | 0.4106 | 0.0758 | slower | [#1782](https://github.com/mag1cfrog/delta-arrow-reader/pull/1782) |
| generator.generator.inline_outer | off | A | 0.7676 | 0.5892 | 0.0471 | 0.5417 | 0.0042 | slower | [#1782](https://github.com/mag1cfrog/delta-arrow-reader/pull/1782) |
| generator.generator.inline_outer | on | A | 0.7614 | 0.5878 | 0.0471 | 0.5410 | 0.0042 | slower | [#1782](https://github.com/mag1cfrog/delta-arrow-reader/pull/1782) |
| string.decode | off | B | 0.1601 | 0.9475 | 0.9027 | 0.0500 | 0.0427 | slower | [#1784](https://github.com/mag1cfrog/delta-arrow-reader/pull/1784) |
| string.decode | on | B | 0.1425 | 0.9597 | 0.9027 | 0.0569 | 0.0427 | slower | [#1784](https://github.com/mag1cfrog/delta-arrow-reader/pull/1784) |
| string.encode | off | A | 0.0189 | 0.0886 | 0.0708 | 0.0184 | 0.0042 | slower | [#1784](https://github.com/mag1cfrog/delta-arrow-reader/pull/1784) |
| string.encode | on | A | 0.0203 | 0.0917 | 0.0708 | 0.0205 | 0.0042 | slower | [#1784](https://github.com/mag1cfrog/delta-arrow-reader/pull/1784) |

All costs are ns per input row after subtracting the matching projection. Each native comparison uses the floor from its own session. The [full table](second-round-1411-owner.csv) includes initial costs and floors, the selected arm and product PRs for the executed path. In the #1752 comparison, ENCODE also benefited from the change to the shared NULL-offset check.

## Changes and retained branches

- sparse-null-offsets. Merged in [#1752](https://github.com/mag1cfrog/delta-arrow-reader/pull/1752) at `3b871a14012f7ad01e9356191f86806f1e0190ff`. [Measurement and samples](https://github.com/mag1cfrog/delta-arrow-reader/pull/1751).
- aligned-offset-blocks. Held `perf/1411-aligned-offset-blocks` at `9f081631003dec366f2ade4fdb34158a8cc28ef7`. [Measurement, reason and samples](https://github.com/mag1cfrog/delta-arrow-reader/pull/1781).
- outer-empty-offset-blocks. Merged in [#1783](https://github.com/mag1cfrog/delta-arrow-reader/pull/1783) at `88908c675d4acc8c0322e5abd0156b1284807427`. [Measurement and samples](https://github.com/mag1cfrog/delta-arrow-reader/pull/1782).
- encode-literal-charset. Held `perf/1411-encode-literal-charset` at `d556edf19d7bd206b7bc89bbbcebe68601c0af1f`. [Measurement, reason and samples](https://github.com/mag1cfrog/delta-arrow-reader/pull/1784).

The group B attribution is in [#1750](https://github.com/mag1cfrog/delta-arrow-reader/pull/1750). The group A attribution is in [#1780](https://github.com/mag1cfrog/delta-arrow-reader/pull/1780). #1411 remains open.
