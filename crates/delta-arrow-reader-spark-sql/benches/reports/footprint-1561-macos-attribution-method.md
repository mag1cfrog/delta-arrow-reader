# Linked release size attribution (#1561)

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB, macOS 26.7.3 (25G342).
Rust 1.96.0, default native release profile.

## Apple Silicon, native macOS

Use the forks-only and linked source and package receipts from the
[baseline](footprint-1561-macos-baseline.md). Preserve both measured
executables. Relink the same sources with the native linker's map
output enabled. Keep optimization, LTO, code generation units and
target unchanged. Compare the section sizes of the mapped and
ordinary binaries. Report any difference before attributing bytes.

Count Mach-O `__TEXT,__text` as code. Count constant text sections
and data made read-only after binding as read-only data. Exclude stubs,
unwind tables and exception tables from these two columns. List bytes
without a retained object label separately. Each address contributes
once even when two symbols use the same code. Check each column
against the Mach-O section totals. Group retained function bodies by
their demangled source family, verify the generic definitions for the
top ten, and count distinct retained copies. The linker's discarded
symbol list accounts for definitions removed before packaging.

Compare selected native Cargo graphs, including feature sets, direct
consumer requirements and historical duplicate families. Distinguish
private function-family costs from shared dependencies. Keep the
package constraints, per-crate table, section receipts and compressed
symbol evidence with the report.
