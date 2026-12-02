# CLI artifact digest revert

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB, native macOS 26.7.3 (25G342).

**Apple Silicon, native macOS.** Sizes are bytes after `/usr/bin/strip` on the ordinary release CLI. The first two columns come from #1683. The last column is a fresh build of product commit `a63e36daefdbe9215faa221ec1532557f339f4d5`. The linked build includes intervening Spark crate changes.

| CLI | Before #1683 | After #1683 | After revert |
| --- | ---: | ---: | ---: |
| Stock | 115,983,200 | 115,999,536 | 115,983,200 |
| Linked proof | 161,352,688 | 161,352,624 | 161,266,608 |

The revert restores the root lockfile, the CLI manifest and the two artifact publication sources byte for byte to the first parent of `6d3ae7a3`. The CLI and lockfile had no intervening edits. The reports and raw samples committed by #1683 remain at their original blobs.

Both builds used Rust 1.96.0, the committed release profile and the #1561 release settings. The stock build used the restored lockfile. The linked proof checkout applied the root fork overrides from `3b5307c7` and the Spark link and planner check from `fce20dec` to the reverted sources. Both stripped binaries returned their version. The linked binary also planned `SELECT 1`. [Original size and timing report](https://github.com/mag1cfrog/delta-arrow-reader/pull/1683)

The stock CLI passed Clippy with warnings denied and its package test suite (353 passed, 0 ignored).
