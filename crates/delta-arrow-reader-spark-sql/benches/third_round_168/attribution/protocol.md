# Current-stage accounting for planning in #1807

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB, native macOS 26.7.3 (25G342).
Every table is Apple Silicon, native macOS.

## Inputs and release proof

Use the committed 30 planning statements, four modes and 25-member logical median. Start with wide_400 and case_200, then the ordinary statements in fixture order and the remaining stress statements. Both release builds start from af818a8681e3d3561a3b502351160c00824c5529. The observed build uses the existing phase observer. Each observed trace must match the canonical release under the Arrow IPC comparator. Reuse the baseline row, type and scan certificates. Capture rule input structures separately from the timers. Link the stage-input archive from #1840.

## Schedule

Use the selected counts from third-round-168-floor-planning-attribution-attempt-01-cells.csv. For each statement collect every count selected by any of its modes or metrics. Collect the logical median's count for every one of its 25 members. Both builds and both A/A arms run each selected case, mode and count in the same session. Alternate the three orders between blocks. Use nine blocks, a 300-second process limit and a 72-hour session limit. Each block has its own compressed archive. The release, phase observer, floor table, proof and protocol digests are recorded with the samples.

Stay on mains power with the lid open and High Power mode active. Use caffeinate and user-interactive QoS. Apply the committed checks for competing processes. Check the host before each call, monitor power and lid during the session and verify both endpoints and the power log. A changed host condition invalidates the session. Preserve the compressed archive and start recovery at block 1. Skip any statement whose result or type disagrees with the reference and report it.

## Decisions

For each mode and phase use that mode's chosen schedule and compare it with native-configured at the same count. Each build has two arms. Compute process medians first, then average the two within-block arm medians for each mode. The gap is the median paired Spark-minus-native change over the nine blocks. The floor is the sum of the two modes' A/A floors. The A/A floor of each mode and build is the maximum of the two arm half-ranges and the absolute difference of their medians. Record the cost of the observer against the canonical release. The canonical release decides the existence and size of a baseline gap. If instrumentation changes the Spark-to-native gap by more than the sum of the two builds' floors, identify its direction and leave any unsupported attribution open.

For each timed observation split the wall cost into direct phases and nested children. Subtract the measured child cost from its parent before adding the other children. Keep uninstrumented time as a separate residual and preserve negative measurement differences. At the process median use the component vector of the observation that supplies the median. For an even sample count use the average vectors of the middle two observations. Average the same two arm vectors used for each block total. Show the component deltas in the observed build's middle-difference block, and show nine-block median and floor for each component. This gives an additive accounting for the observed median gap. Report the share of the canonical gap explained by named source stages with matching trace evidence and the amount left open. Do not credit an unexplained residual or add a child and its parent to the explained share. Where a physical operator lacks a full expression count, mark the missing structure explicitly and retain the affected share as unproved.

This session classifies attribution. It does not approve a candidate.
