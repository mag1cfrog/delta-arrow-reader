# Positive literal substring bounds on offset Utf8 input

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB, native macOS 26.7.3 (25G342).

**Apple Silicon, native macOS.** The Group B attribution found both SUBSTR spellings about 1.04 ns/input row above native, including the required result cast. Source `3d2668857942f83de9fc306b94de9eefcb1064a6` is staging after the accepted CONCAT change. Candidate `8f284646` differs in Spark's substring adapter: it delegates a positive literal position and nonnegative literal length on offset Utf8 arrays to native substr, then casts back to Utf8. [Attribution](../reports/second-round-1388-group-b.md)

Use the full-output admission and paired schedule in [the first string comparison](1388-capacity.md), with the exact sources and input manifests in [this protocol](1388-substr.json). Run both native macOS release builds on mains with the lid open, High Power mode, sleep prevention and verified user-interactive QoS on the main and worker threads. Do not run any other build or benchmark. Check conditions at both endpoints and monitor power transitions. Preserve an interrupted run and restart at block one. Omit the Linux affinity, address-space and RSS controls.

Both scalar spellings are targets. The SF1 substring and combined string statements exercise the same adapter, and every native configuration is a control. Verify every row, executed type, source read and partition count as applicable against the closing references before timing. A mismatching shape is excluded and reported. Run nine blocks, one warmup and nine retained iterations per process. Alternate the order of cases, configurations and releases each block. Run before, after and two staging A/A arms, at most 432 processes and 300 seconds per process, bounded to four hours.

For each of the two target spellings, require at least one ANSI mode faster beyond its floor and neither mode slower. No admitted control may be slower after applying the unchanged-instruction and state-layout rule of #1560. Use median paired changes and the maximum of the A/A median separation and both arm half-ranges. Values equal to the floor are within it. Missing target blocks cannot pass. Publish all samples and retain a candidate that misses the merge rule.

## Pre-run correction

The initial candidate failed two local differential tests before timing. It passed Spark's Utf8 return field to the native UDF, which produces Utf8View, so the native UDF rejected the call before the final cast. The updated candidate supplies the native intermediate field type and still casts to the declared Spark type. The inputs, comparison, schedule and pass rule are unchanged. No timing samples were collected for the initial implementation.
