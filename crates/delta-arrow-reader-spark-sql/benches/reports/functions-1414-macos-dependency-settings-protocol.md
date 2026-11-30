# JSON_TUPLE and WIDTH_BUCKET argument preparation (#1414)

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB, macOS 26.7.3 (25G342).
Rust 1.96.0 release. Apple Silicon, native macOS.

Profile the two locked datafusion-spark 54.1.0 UDFs. The original
JSON_TUPLE statement supplies one literal field name. WIDTH_BUCKET
supplies two literal boundaries and a literal count. The scratch build
takes the package from its verified registry archive and inserts clocks
around the adapter call and its inner kernel. For JSON the outer clock
starts before array conversion and stops at kernel return. For the bucket
function it spans the call to the scalar adapter. The inner clock
records the number of rows fed to the kernel. Subtract its duration
from the enclosing clock for each query before taking medians.
The difference includes argument expansion and the adapter around it.
Each inner-kernel measurement includes the complete per-row loop.

Compare the complete million-row outputs and executed types from the
scratch and ordinary staging releases in each ANSI mode. Exclude a
case if they differ. Run two A/A arms of the scratch release, with nine
alternating blocks and nine retained samples per process. Bound each
process at 130 seconds and the full session at 90 minutes. Use mains
and High Power, prevent sleep and verify user-interactive QoS on main
and worker threads. macOS selects the cores. Omit Linux CPU pinning,
the address-space limit and peak RSS. Allow no competing build or timing.

For each measured phase, use the median of process medians in ns per
input row. Its floor is the greatest of the absolute difference of the
two arm medians and their two half-ranges. Confirm repeated argument
preparation if every retained query records one million kernel rows
and the locked adapter expands scalar arguments to that length by
batch. Report its measured share of invocation and whether it clears
the phase floor in each mode. A missing count or a failed process
leaves that cell unconfirmed. Use ordinary paired release builds to
decide each product change.
