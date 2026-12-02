# Restart of the IN-1000 analyzer comparison

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB, native macOS 26.7.3 (25G342).

[Attempt 1](../reports/second-round-1390-presence-interrupted-01.md) ended in block 3 after a lid closure and a change to battery. Its 10,080 observations stay in their own archive. A fresh host check found mains power, open lid and High Power mode again.

## Apple Silicon, native macOS

Start at block 1 in a new sample directory after the evidence PR's local verification finishes. Use both original release binaries and their verified preflight outputs. Check the binary hashes, the original protocol hash, 678 plan traces and 240 complete reference checks. Use the [same nine-block schedule, power controls and pass rule](1390-subquery-presence.md) for all 30 statements. Check mains and lid before launch, throughout the session and at the end. A new interruption invalidates the entire attempt and its samples remain separate.
