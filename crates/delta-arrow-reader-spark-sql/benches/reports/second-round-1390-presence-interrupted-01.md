# Interrupted IN-1000 subquery analyzer comparison, attempt 1

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB, native macOS 26.7.3 (25G342).

The lid closed and the Mac switched from mains to battery during block 3. The power check stopped the session at 2026-12-02T16:52:02.125675+00:00. The attempt started at 2026-12-02T16:44:29.025303+00:00 on mains with the lid open. The last check found the lid closed and the machine on battery. The paired pass rule has no result from this attempt. Candidate `8940412f0d7cf7a078d5f4f18c5a0e9fcd4c56b2` remains available on `perf/1390-subquery-presence`.

## Apple Silicon, native macOS

| Block | Completed processes | Retained plans | Planned processes |
| --- | ---: | ---: | ---: |
| 1 | 480 | 4,320 | 480 |
| 2 | 480 | 4,320 | 480 |
| 3 | 160 | 1,440 | 480 |
| 4 through 9 | 0 | 0 | 2,880 |

The archive contains 1,120 processes and 10,080 retained plans. All 678 planning traces agreed before the run. The complete rows, executed types and scan checks matched the committed references in all 240 statement, mode and release combinations. The targeted differential test passed with the workspace SQL feature enabled.

A recovery uses a fresh directory and starts at block 1 after mains, open lid and High Power mode are verified. Keep this attempt's samples separate from the recovery and the final comparison.

[Precommitted protocol](../second_round_168/1390-subquery-presence.md), [all retained samples](second-round-1390-presence-interrupted-01-samples.jsonl.gz), [release and power evidence](second-round-1390-presence-interrupted-01-session.json.gz), [full typed reference comparison](second-round-1390-presence-interrupted-01-proof.json.gz).
