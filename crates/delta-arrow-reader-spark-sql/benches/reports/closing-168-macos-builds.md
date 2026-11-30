# Closing comparison builds and inputs

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB, native macOS 26.7.3 (25G342).

## Apple Silicon, native macOS

The original #1560 release uses `70a77d2df0ab6a475211a361c6e5048f01c73df3`. The closing release uses final staging `ced1c29dbd34b939aca7456ec2a6a432b7507357`. Both were built on this Mac with Rust 1.96.0. Each release has ten measurement drivers, an untimed full-row function probe and the stock CLI. All 24 executable hashes matched their build receipts. [Build receipts](closing-168-macos-builds.json).

All 14 overlaid driver files and the three appended Cargo bench declarations matched between the two releases. The final product manifest contains #1675's datafusion-spark dependency and local patch. Each overlaid manifest was reconstructed from its own pinned source and the common bench declarations. The two untimed function probes also have identical driver source. The ten rebuilt original executable hashes differ from the archived #1560 hashes. The closing comparison uses the two fresh releases in the same session. [Committed protocol](../macos_closing/protocol.md).

The six Parquet files, base Delta log and derived Delta log matched the committed fixture hashes. The snapshot has 6,001,215 rows and 81 columns. Both releases passed all 12 untimed adapter checks. [Fixture and check receipts](closing-168-macos-inputs.json), [original checks](closing-168-macos-original-self-check.json.gz), [final checks](closing-168-macos-final-self-check.json.gz).
