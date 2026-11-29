# NULLIF phase attribution on Apple Silicon (#620)

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB, macOS 26.7.3 (25G342).
Native arm64 Rust 1.96.0 release. Staging product `b707a1c3`.

## Apple Silicon, native macOS

The #1560 table has 72 input shapes with two ANSI modes each. This
diagnostic covers all 144 dedicated comparisons and the general function
sweep BIGINT case in both modes. The adapter orders the cells by their
largest baseline gap per input row and reverses the cell and arm order
on every other block. Each of nine blocks runs two copies of the same
instrumented release for native, ANSI off and ANSI on with one warmup and
nine retained samples each. The session is bounded at 90 minutes and
each process at three minutes.

Run on mains with High Power and sleep prevented. The shared adapter
sets and checks user-interactive QoS on driver and worker threads to
favor the performance cores. macOS provides no hard core affinity here.
The adapter omits Linux CPU pinning, address-space limits and peak RSS.
No other build or benchmark runs during this session.

Check all 72 dedicated shapes against the committed fixture, exact
executed types, native IPC and the expected formula before timing.
Check the general function case against the committed sweep harness's
typed native result. The benchmark also checks the dedicated formula
on each invocation. The clocks run in the actual physical path and
record the NULLIF dispatch, kernel call and argument field setup for
both engines. Spark clocks include normalization, equality and output
validity, plus selected batch, computed-left filtering and scatter
when taken. The phase totals include worker threads. Argument-field and
kernel clocks are nested inside dispatch. Normalization, equality and
validity are nested inside the Spark kernel. Keep these levels separate
when assigning cost.

Report phase medians per input row and A/A floors from the two arms.
Use the greatest of the absolute A/A median difference and each arm's
half-range. A phase is a candidate cause only when its measured cost
exceeds that phase's floor and the native equivalent or source path
explains the difference. Report the dispatch delta and the phases that
account for it, with any remaining difference. Scratch clocks can
perturb execution. The profile does not authorize a merge, which
requires a separate uninstrumented comparison under #1560.

The archived `perf/620-nullif-selection` tip `199915cd6` retains the
pre-rebase NULLIF benchmark and receipts. Its product commit
`46bfb58d5` is patch-equivalent to `72ff89251`, merged by #1517. No
product candidate remains to replay from that branch.
