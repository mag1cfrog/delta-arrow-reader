# Shared Chumsky parser finalization (#1561)

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB, macOS 26.7.3 (25G342).
Rust 1.96.0. [Pinned products and linked proofs](../macos_footprint/parser-finalization.json).

## Apple Silicon, native macOS

The 0.12 parser method accounts for 1,281,048 bytes in 565 Sail
instantiations. Share the expression that extracts or constructs the
final error. Keep its position before error-list collection and retain
the original evaluation order, including successful parses. The
check-only method and the separate XPath parser keep their original
implementations.

Build the ordinary trial with the baseline release flags and native
target. Compare its stripped bytes with the sealed ordinary linked
baseline. Check the native version, trivial BIGINT query, executed
type and Spark planning probe in both. Run registry and local parsers
side by side on committed valid and invalid inputs. Compare the output,
full error descriptions and state changes.

A trial at or above the baseline size is held. A smaller trial proceeds
to startup and hot-path checks. Pair its fresh-process startup with the
ordinary linked baseline using the same QoS overlay, nine blocks and
fresh A/A arms. Check affected SQL planning, parsing and function
execution by the #1560 rules with complete result agreement. Commit
the exact cell schedule before running it. Merge only with a smaller
stripped linked executable, passing timing gates, review, formatting,
strict Clippy and full workspace tests. Commit compressed samples for
every session.
