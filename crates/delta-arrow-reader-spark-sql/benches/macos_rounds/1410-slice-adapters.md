# Isolated SLICE adapter attribution (#1410)

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB, macOS 26.7.3 (25G342).

The [maintainer scope](https://github.com/mag1cfrog/delta-arrow-reader/issues/1410#issuecomment-7154430753)
asks for separate measurements of SLICE's field adapter and ordered
row-error interface. All eighteen #1410 Mac baseline cells are
within their floors. These are attribution builds in a detached
scratch checkout. The measured function and the full workspace
inputs on staging remain the basis for the round decision.

The original `SLICE(arr, 1, 2)` statement and native array slice come
from the [committed manifest](../array_functions_1410/manifest.json).
The sealed #1615 release has the same product and test inputs as
the staging head. Build each Rust 1.96.0 variant from that source
with the same function harness overlay and one isolated Sail edit.

- [Field adapter](1410-slice-field.json) calls the native kernel
  directly in the existing positive scalar path for nullable
  elements. The required-element restoration, result field planning
  and ordered-error interface retain their original paths.
- [Row-error interface](1410-slice-row-errors.json) selects ordinary
  evaluation for a plain List or LargeList column with nullable
  elements and positive integral literal coordinates whose end fits
  Int32. The same field adapter and native kernel execute. All other
  inputs retain the original ordered-error route.

The clocks start after physical planning. This measures the runtime
field adapter on nullable-element input. The work required to restore
a required element field and plan the output schema is outside
this fixture.

For each variant, verify all one million rows, executed types,
native agreement and the selected SLICE route in both ANSI modes.
Use up to five minutes per preflight process and 15 minutes total.
A result or type mismatch excludes SLICE from timing in that variant.
Record each plan and its exact rows and type receipt.

Follow the [paired conditions](1409-checked-utc-output-tag.md) for
mains power, High Power mode, sleep prevention and verified
user-interactive QoS. Linux CPU pinning, the address-space limit
and peak RSS are omitted. Run field first and row errors second,
with no overlapping sessions or builds.

Each session runs staging, one isolated build and two staging A/A
arms over all three modes, reversing cells and arms in alternate
blocks. Use nine blocks and nine retained samples per process.
Bound each session to 108 processes, 130 seconds per process and
30 minutes overall. Keep every emitted raw sample.

Report paired medians in ns per input row above projection. Apply
the #1560 floor from the two A/A arms. An adapter's observed effect
is resolvable only when its paired median exceeds its floor in
absolute value. A slower untouched control requires the normalized
instruction and state-layout comparison before interpretation.
The measurements attribute each cost independently. A result within
its floor stays open for Linux x86 confirmation.
