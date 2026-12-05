# Second-round results for 26 integer and other arithmetic rows

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB. Apple Silicon, native macOS 26.7.3 (25G342).

The inventory assigns 17 group B rows and nine group A rows to #1412. Each row compares Spark with its native statement. When a candidate was held, the staging arm supplies the selected cost.

## Apple Silicon, native macOS

| Statement | ANSI | Group | Initial gap | Selected Spark | Native | Selected gap | Floor | Result | Session |
| --- | --- | --- | ---: | ---: | ---: | ---: | ---: | --- | --- |
| aggregate.aggregate.try_sum | off | B | 0.3892 | 0.7773 | 0.4001 | 0.3929 | 0.0168 | slower | [#1745](https://github.com/mag1cfrog/delta-arrow-reader/pull/1745) |
| aggregate.aggregate.try_sum | on | B | 0.3931 | 0.7774 | 0.4001 | 0.3880 | 0.0168 | slower | [#1745](https://github.com/mag1cfrog/delta-arrow-reader/pull/1745) |
| bitwise.op_7e | off | B | 0.1226 | 0.3295 | 0.3523 | -0.0353 | 0.0956 | not resolvable on Apple Silicon | [#1748](https://github.com/mag1cfrog/delta-arrow-reader/pull/1748) |
| bitwise.op_7e | on | B | 0.1292 | 0.3042 | 0.3523 | -0.0383 | 0.0956 | not resolvable on Apple Silicon | [#1748](https://github.com/mag1cfrog/delta-arrow-reader/pull/1748) |
| math.op_25 | off | B | 0.1811 | 1.6838 | 1.4385 | 0.2144 | 0.2242 | not resolvable on Apple Silicon | [#1747](https://github.com/mag1cfrog/delta-arrow-reader/pull/1747) |
| math.op_2a | on | A | 0.5398 | 1.1844 | 0.6220 | 0.5560 | 0.0253 | slower | [#1778](https://github.com/mag1cfrog/delta-arrow-reader/pull/1778) |
| math.op_2b | on | A | 0.4500 | 1.0265 | 0.5618 | 0.4729 | 0.0199 | slower | [#1778](https://github.com/mag1cfrog/delta-arrow-reader/pull/1778) |
| math.op_2d | on | A | 0.4548 | 1.0286 | 0.5638 | 0.4683 | 0.0268 | slower | [#1778](https://github.com/mag1cfrog/delta-arrow-reader/pull/1778) |
| math.op_2f | off | B | 0.1414 | 2.0143 | 1.7847 | 0.1617 | 0.2564 | not resolvable on Apple Silicon | [#1747](https://github.com/mag1cfrog/delta-arrow-reader/pull/1747) |
| math.op_2f | on | B | 0.0831 | 1.8778 | 1.7847 | 0.0903 | 0.2564 | not resolvable on Apple Silicon | [#1747](https://github.com/mag1cfrog/delta-arrow-reader/pull/1747) |
| math.hex | off | B | 1.7428 | 10.7757 | 8.6903 | 2.1557 | 0.3321 | slower | [#1744](https://github.com/mag1cfrog/delta-arrow-reader/pull/1744) |
| math.hex | on | B | 1.7302 | 10.8975 | 8.6903 | 2.1793 | 0.3321 | slower | [#1744](https://github.com/mag1cfrog/delta-arrow-reader/pull/1744) |
| math.mod | off | B | 0.1151 | 1.5759 | 1.3759 | 0.1676 | 0.1670 | slower | [#1747](https://github.com/mag1cfrog/delta-arrow-reader/pull/1747) |
| math.negative | on | B | 0.0539 | 0.4442 | 0.3591 | 0.0393 | 0.2471 | not resolvable on Apple Silicon | [#1748](https://github.com/mag1cfrog/delta-arrow-reader/pull/1748) |
| math.try_add | off | A | 0.4622 | 1.0230 | 0.5591 | 0.4580 | 0.0161 | slower | [#1778](https://github.com/mag1cfrog/delta-arrow-reader/pull/1778) |
| math.try_add | on | A | 0.4490 | 1.0277 | 0.5591 | 0.4615 | 0.0161 | slower | [#1778](https://github.com/mag1cfrog/delta-arrow-reader/pull/1778) |
| math.try_divide | off | B | 0.1273 | 1.2799 | 1.1006 | 0.1706 | 0.1577 | slower | [#1747](https://github.com/mag1cfrog/delta-arrow-reader/pull/1747) |
| math.try_divide | on | B | 0.1281 | 1.2454 | 1.1006 | 0.1697 | 0.1577 | slower | [#1747](https://github.com/mag1cfrog/delta-arrow-reader/pull/1747) |
| math.try_mod | off | B | 0.1832 | 1.5965 | 1.5387 | 0.0438 | 0.2234 | not resolvable on Apple Silicon | [#1747](https://github.com/mag1cfrog/delta-arrow-reader/pull/1747) |
| math.try_mod | on | B | 0.1814 | 1.5942 | 1.5387 | 0.1815 | 0.2234 | not resolvable on Apple Silicon | [#1747](https://github.com/mag1cfrog/delta-arrow-reader/pull/1747) |
| math.try_multiply | off | A | 0.5462 | 1.1664 | 0.6299 | 0.5347 | 0.0225 | slower | [#1778](https://github.com/mag1cfrog/delta-arrow-reader/pull/1778) |
| math.try_multiply | on | A | 0.5453 | 1.1700 | 0.6299 | 0.5377 | 0.0225 | slower | [#1778](https://github.com/mag1cfrog/delta-arrow-reader/pull/1778) |
| math.try_subtract | off | A | 0.4457 | 1.0206 | 0.5472 | 0.4670 | 0.0554 | slower | [#1778](https://github.com/mag1cfrog/delta-arrow-reader/pull/1778) |
| math.try_subtract | on | A | 0.4373 | 1.0182 | 0.5472 | 0.4655 | 0.0554 | slower | [#1778](https://github.com/mag1cfrog/delta-arrow-reader/pull/1778) |
| shape.decimal_division_round | off | B | 1.9262 | 20.7702 | 20.1707 | 0.7247 | 0.5328 | slower | [#1742](https://github.com/mag1cfrog/delta-arrow-reader/pull/1742) |
| shape.decimal_division_round | on | B | 1.9207 | 20.9835 | 20.1707 | 0.7385 | 0.5328 | slower | [#1742](https://github.com/mag1cfrog/delta-arrow-reader/pull/1742) |

All costs are ns per input row after subtracting the matching projection. Each native comparison uses the floor from its own session. The [full table](second-round-1412-owner.csv) includes the initial costs, initial floor and selected arm.

## Changes and retained branches

- decimal-round-factor. Merged in [#1743](https://github.com/mag1cfrog/delta-arrow-reader/pull/1743) at `e54afad52e7153e97839687c97859fb65d52c4e9`. [Measurement and samples](https://github.com/mag1cfrog/delta-arrow-reader/pull/1742).
- hex-sign-prefix. Held `perf/1412-hex-sign-prefix` at `3df07d05decca9980cc3d9790f99d4f96ca51f4c`. [Measurement, reason and samples](https://github.com/mag1cfrog/delta-arrow-reader/pull/1744).
- try-sum-subtotal. Held `perf/1412-try-sum-subtotal` at `c5bdff1e3960a440c242cc8f55c1c4e08d117011`. [Measurement, reason and samples](https://github.com/mag1cfrog/delta-arrow-reader/pull/1745).
- integer-divisor-mask. Held `perf/1412-integer-divisor-mask` at `a7dcbb8fd8f9125d14faa71b785c11c1ab85d026`. [Measurement, reason and samples](https://github.com/mag1cfrog/delta-arrow-reader/pull/1746).
- try-divide-int-mask. Held `perf/1412-try-divide-int-mask` at `6fd2b76a9284ed31264474a7eb505ba996f6d1f3`. [Measurement, reason and samples](https://github.com/mag1cfrog/delta-arrow-reader/pull/1747).
- bigint-complement. Merged in [#1749](https://github.com/mag1cfrog/delta-arrow-reader/pull/1749) at `398064b3fa00bf26c0c78a79df8e3ed39d63c4a6`. [Measurement and samples](https://github.com/mag1cfrog/delta-arrow-reader/pull/1748).
- sparse-null-slots. Held `perf/1412-sparse-null-slots` at `02a135764692e634a73969cdc27c72f9f88413af`. [Measurement, reason and samples](https://github.com/mag1cfrog/delta-arrow-reader/pull/1776).
- equal-input-validity. Held `perf/1412-equal-input-validity` at `68122620947eb383f75b3deb088a1d312548418a`. [Measurement, reason and samples](https://github.com/mag1cfrog/delta-arrow-reader/pull/1777).
- checked-widening-annotation. Held `perf/1412-checked-widening-annotation` at `6addb5271e79f3ac0380601799c9088825d9d561`. [Measurement, reason and samples](https://github.com/mag1cfrog/delta-arrow-reader/pull/1778).

The group B attribution is in [#1741](https://github.com/mag1cfrog/delta-arrow-reader/pull/1741). The group A attribution is in [#1775](https://github.com/mag1cfrog/delta-arrow-reader/pull/1775). #1412 remains open.
