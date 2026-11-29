# Literal argument expansion in six Spark functions (#1414)

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB, macOS 26.7.3 (25G342).
Apple Silicon, native macOS. Rust 1.96.0 release.

The six statements in the protocol run on the original million-row input.
Each uses one scalar string for a schema, format or URL part. The source
passes that scalar to the array adapter with the default padding hint. The
scratch build counts the slots and times the scalar-to-array call and the
subsequent inner kernel separately. It uses the locked adapter body and the
original kernel. The clocks run once per scalar or kernel invocation.
All six statements lack a native reference. Before timing, compare the
complete rows and executed types from the scratch and ordinary staging
executables in both ANSI modes.

Run two arms of the scratch release, nine blocks with alternating case, ANSI
and arm order. Each process has one warm-up and nine retained queries.
Use mains and High Power, prevent sleep, and check user-interactive QoS on
the main and worker threads. The macOS scheduler selects the cores. Omit
Linux CPU pinning, the address-space limit and peak RSS. No other build or
benchmark may run. Allow 130 seconds per process and three hours overall.

For each phase, compute the median of per-process median ns per input row.
Its A/A floor is the largest of the absolute difference of the arm medians
and the two arm half-ranges. Attribute repeated scalar expansion when
the retained query counts show one million scalar slots and more slots
than calls in each mode. Report whether its time clears its floor and its
share of the two measured phases. If the counts disagree, leave the cause
unconfirmed. A missing result, a type difference or a failed process
excludes that case. The ordinary paired release run decides any product
change.
