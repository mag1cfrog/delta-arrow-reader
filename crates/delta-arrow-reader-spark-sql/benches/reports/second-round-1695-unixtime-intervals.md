# Default FROM_UNIXTIME across release graphs

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB. Apple Silicon, native macOS 26.7.3 (25G342).

All 23 releases agreed with the committed one-million-row reference and executed types in native and both Spark ANSI modes. All nine blocks completed on mains with the lid open. The archive contains 16,281 retained observations from 1,809 processes.

## Apple Silicon, native macOS - release pairs

The change is the median paired difference in ns per input row after projection subtraction. Each parenthesis gives the later release's A/A floor.

| Earlier | Later | Native change (floor) | ANSI off change (floor) | ANSI on change (floor) |
| --- | --- | ---: | ---: | ---: |
| baseline_suffix | fixed_1568 | -0.564 (2.387) | +0.505 (3.150) | +0.307 (2.258) |
| fixed_1568 | fixed_1578 | +0.762 (0.982) | -1.075 (1.629) | -2.078 (2.393) |
| fixed_1578 | fixed_1584 | +1.009 (2.978) | +2.611 (1.640) | +4.206 (5.034) |
| fixed_1584 | fixed_1586 | -1.731 (1.706) | -0.136 (2.083) | -1.117 (6.969) |
| fixed_1586 | fixed_1588 | +0.415 (12.442) | -3.521 (2.124) | -0.978 (5.200) |
| fixed_1588 | fixed_1590 | -0.402 (1.085) | +4.236 (1.802) | +1.326 (6.013) |
| fixed_1590 | fixed_1591 | +0.086 (2.965) | -2.850 (2.391) | -0.016 (3.693) |
| fixed_1591 | fixed_1595 | -0.487 (2.028) | -1.491 (1.639) | -2.440 (8.585) |
| fixed_1595 | fixed_1599 | -0.055 (17.613) | +3.864 (2.501) | +3.443 (3.613) |
| fixed_1599 | fixed_1601 | -0.042 (3.007) | -4.496 (1.492) | -5.191 (5.460) |
| fixed_1601 | fixed_1603 | +0.070 (16.245) | +0.538 (1.830) | +2.295 (3.392) |
| fixed_1603 | fixed_1609 | +1.665 (3.277) | +1.133 (1.384) | -0.883 (4.003) |
| fixed_1609 | fixed_1610 | -1.420 (2.448) | +2.550 (2.146) | +4.355 (3.876) |
| fixed_1610 | fixed_1614 | +0.063 (2.110) | -0.821 (1.866) | -3.046 (4.787) |
| fixed_1614 | fixed_1615 | +0.591 (0.605) | -3.345 (1.570) | -1.739 (4.462) |
| fixed_1615 | fixed_1618 | +0.142 (2.160) | +5.717 (1.996) | +5.147 (4.286) |
| fixed_1618 | fixed_1620 | -0.112 (4.588) | -2.777 (1.786) | -2.087 (4.122) |
| fixed_1620 | fixed_1621 | -0.433 (1.363) | +1.411 (2.971) | +0.652 (5.926) |
| fixed_1621 | fixed_1623 | +1.425 (1.751) | -1.309 (1.631) | -0.229 (8.309) |
| fixed_1623 | fixed_1624 | -1.482 (1.382) | +0.005 (2.542) | -0.708 (9.828) |
| fixed_1624 | fixed_1625 | +1.428 (1.866) | -2.784 (1.311) | -1.636 (9.435) |
| fixed_1625 | fixed_1632 | -1.210 (2.604) | +3.535 (1.626) | +2.492 (6.234) |
| baseline_suffix | fixed_1632 | -0.323 (2.604) | +3.714 (1.626) | +3.403 (6.234) |
| baseline_suffix | fixed_1578 | -0.200 (0.982) | +0.961 (1.629) | -1.528 (2.393) |
| baseline_suffix | fixed_1584 | +0.898 (2.978) | +3.219 (1.640) | +3.466 (5.034) |
| baseline_suffix | fixed_1586 | -0.234 (1.706) | +3.159 (2.083) | +1.731 (6.969) |
| baseline_suffix | fixed_1588 | +0.102 (12.442) | -1.065 (2.124) | -0.733 (5.200) |
| baseline_suffix | fixed_1590 | -0.500 (1.085) | +3.479 (1.802) | +1.246 (6.013) |
| baseline_suffix | fixed_1591 | -0.379 (2.965) | -0.201 (2.391) | +0.641 (3.693) |
| baseline_suffix | fixed_1595 | -0.652 (2.028) | -0.299 (1.639) | -1.428 (8.585) |
| baseline_suffix | fixed_1599 | -0.541 (17.613) | +2.795 (2.501) | +2.442 (3.613) |
| baseline_suffix | fixed_1601 | -0.604 (3.007) | -0.701 (1.492) | -2.423 (5.460) |
| baseline_suffix | fixed_1603 | -0.229 (16.245) | +0.161 (1.830) | -0.029 (3.392) |
| baseline_suffix | fixed_1609 | +1.788 (3.277) | +0.399 (1.384) | -0.895 (4.003) |
| baseline_suffix | fixed_1610 | +0.227 (2.448) | +2.998 (2.146) | +3.652 (3.876) |
| baseline_suffix | fixed_1614 | -0.004 (2.110) | +2.244 (1.866) | +1.004 (4.787) |
| baseline_suffix | fixed_1615 | +0.281 (0.605) | -0.711 (1.570) | -0.529 (4.462) |
| baseline_suffix | fixed_1618 | +0.073 (2.160) | +4.297 (1.996) | +2.078 (4.286) |
| baseline_suffix | fixed_1620 | +0.101 (4.588) | +2.087 (1.786) | +2.592 (4.122) |
| baseline_suffix | fixed_1621 | -0.167 (1.363) | +3.145 (2.971) | +2.511 (5.926) |
| baseline_suffix | fixed_1623 | +1.447 (1.751) | +2.710 (1.631) | +1.919 (8.309) |
| baseline_suffix | fixed_1624 | -0.112 (1.382) | +2.963 (2.542) | +1.359 (9.828) |
| baseline_suffix | fixed_1625 | +1.306 (1.866) | +0.060 (1.311) | +0.483 (9.435) |

## Release and code evidence

- baseline_suffix. Source `70a77d2df0ab6a475211a361c6e5048f01c73df3` with only the #1690 formatter change applied. Measured binary `403e8564113b6ec6fe4b52cd641c0f8fd6fee2e232ecdcd628c099a7c8e230b3`. [Full row and type checks](second-round-1695-unixtime-intervals-proof-fixed_1568.json.gz).
- fixed_1568. Source `cd8351ee2073dc465f7b20a2fa61108414bcfa7f` with only the #1690 formatter change applied. Measured binary `fa6b0ccd7bac0e30d0826d0c7b45ca56afa774e20b679acc7107d7a3a77b7b0e`. [Full row and type checks](second-round-1695-unixtime-intervals-proof-fixed_1568.json.gz).
- fixed_1578. Source `1b6eefe0cb10726018b189ac7dcd8132157f585e` with only the #1690 formatter change applied. Measured binary `29542679b825ab5c3a0d3cf9b89c26b580bd7db7c7e1574cc060a80a11040991`. [Full row and type checks](second-round-1695-unixtime-intervals-proof-fixed_1578.json.gz).
- fixed_1584. Source `358f70476cee02c19e63007fc66ddf840cc8e537` with only the #1690 formatter change applied. Measured binary `5774090534241da63f58b9db947089e7e971708c2ab04191137d2989a94ec2c2`. [Full row and type checks](second-round-1695-unixtime-intervals-proof-fixed_1584.json.gz).
- fixed_1586. Source `155c7b98c2044a22112c4b8273b8da946e3dcf1e` with only the #1690 formatter change applied. Measured binary `c7c26e63b199e32506a870118f61a315f3176111f99c32e9fb277a3294464ba7`. [Full row and type checks](second-round-1695-unixtime-intervals-proof-fixed_1586.json.gz).
- fixed_1588. Source `c812f96dc34fdc5f4e95ef5ea7642596ad388ac0` with only the #1690 formatter change applied. Measured binary `f7a9f94ac707ac506068f19ae167bf7d9dba7095a86a0a790c459792daf34147`. [Full row and type checks](second-round-1695-unixtime-intervals-proof-fixed_1588.json.gz).
- fixed_1590. Source `ad5cbf396626754fda24af5888d8fc6abf8114a6` with only the #1690 formatter change applied. Measured binary `5851e8fa00413d3b994ab8889fc0302f114fb697ec44654f606874af57161e9f`. [Full row and type checks](second-round-1695-unixtime-intervals-proof-fixed_1590.json.gz).
- fixed_1591. Source `32ae13602e24af258e17c66668d02cb9e8327e2a` with only the #1690 formatter change applied. Measured binary `dd614b5eb7b2cc7a9c6423facef9b311c35b15c757d4c42afc05ba5ced0ee948`. [Full row and type checks](second-round-1695-unixtime-intervals-proof-fixed_1591.json.gz).
- fixed_1595. Source `1ef7a230ed10b5de1a5c72d8d85339093d745e0d` with only the #1690 formatter change applied. Measured binary `5a69f0d6bd548f7e80e01e5498a71dfcc6e62a858eed6f7a4df0c35d8093c757`. [Full row and type checks](second-round-1695-unixtime-intervals-proof-fixed_1595.json.gz).
- fixed_1599. Source `4e9694867ddf4eeef16d80cf7b08709c87eed6ff` with only the #1690 formatter change applied. Measured binary `b7916fcdd4a011dd32bd9a657f085f3cc84b4e897eb471454b3a42d5ca2b01a7`. [Full row and type checks](second-round-1695-unixtime-intervals-proof-fixed_1599.json.gz).
- fixed_1601. Source `b172d6bed810b7d48dab7f8eb943c29910e8a6cf` with only the #1690 formatter change applied. Measured binary `c6a5d06b23dd4836311d5d8d7080507f0ead599002dcee3a2d04e9aff432d73d`. [Full row and type checks](second-round-1695-unixtime-intervals-proof-fixed_1601.json.gz).
- fixed_1603. Source `6f3e1713559c723e7deef00afc9403c9c85cc5f5` with only the #1690 formatter change applied. Measured binary `d7a46eb1e1c432609f89d93bf4d18f7792f7b8315206485206d5a510f9bd845c`. [Full row and type checks](second-round-1695-unixtime-intervals-proof-fixed_1603.json.gz).
- fixed_1609. Source `0545830fe589b0101cc0e87536f4f8105991687c` with only the #1690 formatter change applied. Measured binary `ef817bcb0a281e0d056b03bd108f28fbe459b4099e23dd22dd355277c006c3ee`. [Full row and type checks](second-round-1695-unixtime-intervals-proof-fixed_1609.json.gz).
- fixed_1610. Source `0784525a5fdf0f509460fbb4406b363ac5e3c026` with only the #1690 formatter change applied. Measured binary `2a5b4a19c3486c6c567fd7b3e46229e818e8085eeb6f2a21b72665dc82f5010d`. [Full row and type checks](second-round-1695-unixtime-intervals-proof-fixed_1610.json.gz).
- fixed_1614. Source `b633df11edbcc6dfb3464c2c9fe390049a18981b` with only the #1690 formatter change applied. Measured binary `b0900b06c1799b00bf77d99522c7496addeb46d1356475a8157abb9669511f33`. [Full row and type checks](second-round-1695-unixtime-intervals-proof-fixed_1614.json.gz).
- fixed_1615. Source `dee3a05c4583017b2b3da3f4c3d81ce5f61e957c` with only the #1690 formatter change applied. Measured binary `f4e4d99eb408b1055c57c89c5777d00866e59954390c194bbf763e1d78276b41`. [Full row and type checks](second-round-1695-unixtime-intervals-proof-fixed_1615.json.gz).
- fixed_1618. Source `37764faf41319b612c9d02a83c92f0067dd9c906` with only the #1690 formatter change applied. Measured binary `91a057a6dea964eb8eba3bcd901ef6178dbcc15aa0e014edcdc6fc690cb297e5`. [Full row and type checks](second-round-1695-unixtime-intervals-proof-fixed_1618.json.gz).
- fixed_1620. Source `19d5ed7f0b3c496b3ad5ede4e5d501299a2a0c82` with only the #1690 formatter change applied. Measured binary `381a4219d2121f9c9019f06a5ac9df2589297e039637a8a6d50a70e1dddeea0f`. [Full row and type checks](second-round-1695-unixtime-intervals-proof-fixed_1620.json.gz).
- fixed_1621. Source `97a9aef0ceb2e8fb04eaee6637a95d320c151dec` with only the #1690 formatter change applied. Measured binary `5be998c8edd26e92752a550523c41d3672629ecde4759b7df129cd8d0017d096`. [Full row and type checks](second-round-1695-unixtime-intervals-proof-fixed_1621.json.gz).
- fixed_1623. Source `45e9ce5dad7d2696e6456adfcfddc0ddc9929cd8` with only the #1690 formatter change applied. Measured binary `efbbf5bcbfd7c08b436576c3d8e5bdb0f9e7641950dfd162314a621c69d68ac9`. [Full row and type checks](second-round-1695-unixtime-intervals-proof-fixed_1623.json.gz).
- fixed_1624. Source `cf314dda546d151343827345bbd90d59f8c5e655` with only the #1690 formatter change applied. Measured binary `bea09b375744ec657cd8706dbde6feb39ca5d83ae1927ea4e033896e83e2a385`. [Full row and type checks](second-round-1695-unixtime-intervals-proof-fixed_1624.json.gz).
- fixed_1625. Source `7302b231d4f621c284825c3d4ab0a2212be2d92f` with only the #1690 formatter change applied. Measured binary `ed6d6034d4e1906ab24bcc5ea19d21362338539be965bcaed05f1d37a71b37fd`. [Full row and type checks](second-round-1695-unixtime-intervals-proof-fixed_1625.json.gz).
- fixed_1632. Source `c9dbe4912cc758803c33cce611c3875f80970f1f` with only the #1690 formatter change applied. Measured binary `ba63bff976aa918e3d0bf5b268cda2a6a3451a9fe4a40233621414bda60180ff`. [Full row and type checks](second-round-1695-unixtime-intervals-proof-fixed_1632.json.gz).

## Finding

Across the full interval Spark increased from 119.985 to 123.938 ns/input row with ANSI off (paired +3.714, floor 1.626), and from 120.920 to 123.815 with ANSI on (+3.403, floor 6.234). Native changed by -0.323 against a floor of 2.604. The ANSI-on endpoint was not resolvable in this session. The first session measured a positive endpoint beyond its own floor in both modes.

Six adjacent increases with ANSI off and two with ANSI on exceeded their floors. Only two met the persistence rule, both with ANSI off. From #1615 to #1618 the increase was +5.717 (floor 1.996). All subsequent releases had positive point estimates against #1615, with a minimum of +0.299 and a final change of +4.707 (floor 1.626). The last step from #1625 to #1632 was +3.535 (floor 1.626). That last step has no later release inside this interval. Neither ANSI-on step met its endpoint floor of 6.234. [All slower adjacent steps, recoveries and endpoint decisions](second-round-1695-unixtime-intervals-persistence.csv).

The measured query has no INLINE generator. The #1618 product files change array-struct field extraction and generator resolution. The #1632 files change checked arithmetic and its planner guard. The frozen query contains no checked arithmetic, and the harness finishes physical planning before measuring execution. Neither edit provides an executed source cause for the cumulative increase.

The clearest change in the generated formatter occurred at #1586. The second formatter went from 620 to 559 instructions and the timestamp converter from 277 to 281. The paired changes across that step were -0.136 (floor 2.083) and -1.117 (floor 6.969) for ANSI off and on. At #1590 the off-mode increase of +4.236 (floor 1.802) reversed at #1601. No change in measured formatter shape coincided with a persistent timing increase. [Per-release formatter and timestamp conversion evidence](second-round-1695-unixtime-intervals-formatter-history.json.gz).

The two sessions locate the remaining cost in the earlier release interval but do not isolate a change to executed source that explains it. No product change was made for this residual. It stays open on #1695 and #168.

At both persistent off-mode steps the selected second formatter has 559 instructions. The timestamp conversion, UTC offset, checked addition and formatting write occur at the same call positions. The UDF receiver and Arrow writer each have size 104 and alignment 8. The normalized UTC offset, checked addition, calendar conversion, numeric display, formatting writer and Arrow string writer match across each pair. Other parts differ. In particular #1615 to #1618 changes argument passing to the per-batch pattern parser, and some formatter addresses remain unresolved. The comparisons do not establish identical whole-query instructions or a per-row cost attributable to either product edit. [#1618 hot path](second-round-1695-unixtime-intervals-fixed_1615-to-fixed_1618-hot-loop.json.gz) and [#1632 hot path](second-round-1695-unixtime-intervals-fixed_1625-to-fixed_1632-hot-loop.json.gz).

[Preregistered protocol](../second_round_168/1695-unixtime-intervals.md), [all decisions](second-round-1695-unixtime-intervals-cells.csv), [block values](second-round-1695-unixtime-intervals-comparisons.json.gz), [session and power record](second-round-1695-unixtime-intervals-session.json.gz), [compressed raw samples](second-round-1695-unixtime-intervals-samples.jsonl.gz).
