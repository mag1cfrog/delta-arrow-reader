# Where the linked CLI adds bytes (#1561)

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB, macOS 26.7.3 (25G342).
Rust 1.96.0. Both native linker maps reproduced every file-backed section of the ordinary release byte for byte. [Method](footprint-1561-macos-attribution-method.md) and [section hashes](footprint-1561-macos-attribution-section-hashes.json).

## Apple Silicon, native macOS

Linking added 45,150,368 stripped bytes over forks-only. Code accounts for 33,400,972 bytes and read-only data for 3,321,050. Of the remaining 8,428,346 bytes, exception frames account for 4,733,180, exception tables for 2,170,452 and unwind information for 778,224. Other sections, segment alignment and link metadata account for the balance. The [complete crate table](footprint-1561-macos-attribution-crate-sizes.csv) includes every object owner, compiler runtime and unattributed bytes.

| Object owner | Added code bytes | Added read-only bytes |
| --- | ---: | ---: |
| sail-plan 0.7.1 | 11,759,912 | 609,493 |
| sail-function 0.7.1 | 6,521,784 | 368,497 |
| sail-sql-analyzer 0.7.1 | 4,521,352 | 83,662 |
| xee-interpreter 0.2.0 | 1,523,560 | 199,130 |
| datafusion-functions-nested 54.1.0 | 1,541,452 | 88,090 |
| sail-logical-plan 0.7.1 | 1,351,516 | 175,282 |
| icu_collator 1.5.0 | 63,004 | 1,115,714 |
| datafusion-spark 54.1.0 | 1,007,576 | 83,517 |
| delta-arrow-reader-cli | 651,212 | 43,674 |
| sail-common-datafusion 0.7.1 | 656,632 | 22,527 |
| xee-xpath-ast 0.1.4 | 626,208 | 11,855 |
| parquet-variant-compute 58.4.0 | 475,268 | 43,609 |

## Retained generic code

Apple Silicon, native macOS. Counts are distinct retained code bodies. A mangled function name can recur in several object files, so unique symbol names are counted separately. The crate owning the emitted object can differ from the crate defining a generic method. Non-generic repeated implementations, including SQLparser Statement equality, are excluded from the ranking.

| Source family | Forks-only bodies | Linked bodies | Linked distinct names | Linked code bytes |
| --- | ---: | ---: | ---: | ---: |
| `core::ptr::drop_in_place<...>` | 54,012 | 70,594 | 33,452 | 20,338,292 |
| `<&T as core::fmt::Debug>::fmt` | 10,185 | 13,537 | 13,537 | 1,931,456 |
| `chumsky::Parser::parse_with_state` | 0 | 731 | 731 | 1,513,000 |
| `<sqlparser::ast::Statement as core::hash::Hash>::hash` | 72 | 80 | 20 | 1,414,992 |
| `<alloc::vec::Vec<...> as alloc::vec::spec_from_iter::SpecFromIter<...>>::from_iter` | 1,939 | 2,613 | 2,613 | 1,392,124 |
| `<alloc::vec::into_iter::IntoIter<...> as core::iter::traits::iterator::Iterator>::try_fold` | 946 | 2,041 | 2,041 | 1,167,436 |
| `datafusion_common::tree_node::Transformed<...>::transform_sibling` | 754 | 2,322 | 2,322 | 1,152,384 |
| `<sqlparser::ast::ddl::CreateTable as core::hash::Hash>::hash` | 72 | 80 | 10 | 939,152 |
| `core::iter::adapters::try_process` | 1,605 | 3,034 | 3,034 | 930,760 |
| `arrow_array::array::print_long_array` | 793 | 910 | 910 | 846,628 |

SQLparser Statement hashing has 80 linked bodies for 20 distinct names, compared with 72 bodies before linking. Chumsky parsing accounts for 731 distinct names and 1,513,000 linked bytes. Of these, Sail SQL analysis emits 466 bodies (1,014,360 bytes), Sail functions emit 99 (266,688), and the XPath crates emit the remaining 166. Chumsky 0.12 duplicates the final error extraction in the first 565 bodies. That code depends on the input and error types, while the outer method also specializes on the parser and its output. This is the parser reduction to test. The SQLparser hash implementations already dominate the forks-only image, and their derived methods delegate to distinct field and hasher operations. The map does not establish interchangeable implementations for those or for the generic iterator, debug and drop routines.

[Generic definitions and both builds](footprint-1561-macos-attribution-generic-families.json). [Forks-only symbols](footprint-1561-macos-attribution-forks-only-text-symbols.jsonl.gz) and [linked symbols](footprint-1561-macos-attribution-linked-text-symbols.jsonl.gz).

## Features and reachable code

All selected Arrow feature sets match across the two graphs. DataFusion adds forwarding features for date/time, encoding, regular expressions, strings and Unicode, whose function implementations were already selected. Nested expressions activate the native nested-function registry measured by #1559. The digest feature adds implementations used by SQL functions, and recursive protection adds stack-growth checks in the optimizer and SQLparser. Removing those registrations or recursion checks would change supported behavior. The datafusion-spark default feature is empty. Its core feature supplies the functions used by the Spark adapter. The [selected features and dependency requirements](footprint-1561-macos-attribution-dependency-inventory.json) identify each change.

The frontend admits queries and the supported metadata commands before calling the query resolver. The vendored resolver rejects Connect relations, Python UDFs, streaming reads and DataFrame-only operations. The proof graph contains no Connect server or Python execution package. The linker also discarded 1,097,608 bytes labelled sail-plan, 444,025 labelled sail-function and 122,345 labelled sail-sql-analyzer. These discarded definitions contribute zero bytes to the retained columns. The SQL grammar that parses unsupported statements remains necessary for diagnostics. [Discarded object bytes](footprint-1561-macos-attribution-linked-dead-bytes.json).

## Duplicate versions and reductions

The Mac graph includes all 26 historical additions of another version of an already-selected package, plus a second cpufeatures version. Chumsky has two versions first introduced together by the linked build. The machine-readable inventory lists the requesting packages and version ranges for every historical and Mac family. Existing constraints do not admit a lock-only unification. ICU 1.x supplies XPath collation and normalization and Spark field-name case mapping, while URL handling requires ICU 2.x. Changing Unicode data versions would need separate behavioral evidence. The two Chumsky interfaces have different parser types. Digest trait families, random-number interfaces, ordered floats, procedural macros and regular-expression automata similarly have consumers pinned to incompatible interfaces.

Two direct consumers merit isolated trials. Sail uses phf 0.13 only for its generated SQL keyword map. Chrono-tz already selects phf 0.12. Compare a regenerated keyword table using 0.12 with the committed tokens and SQL corpus. The stock CLI alone selects sha2 0.10 for artifact digests. The linked DataFusion packages already select 0.11. Compare the existing CLI digest output after aligning its direct dependency. The 0.10 object contributes 7,776 linked code bytes. Together with the Chumsky finalization above, these are the three named reduction trials. Each requires a smaller stripped linked executable and the applicable correctness and timing gates.

## Function-family dependencies

Apple Silicon, native macOS. Each row counts packages that disappear from the selected graph when the family roots are removed and that were absent from forks-only. The byte counts cover their retained objects. Shared libraries and generic functions emitted in Sail objects are outside these exclusive totals.

| Family | Exclusive packages | Code bytes | Read-only bytes |
| --- | ---: | ---: | ---: |
| XML and XPath | 65 | 2,927,624 | 1,502,152 |
| sketches | 1 | 222,560 | 143,419 |
| JSON and VARIANT | 6 | 50,564 | 5,226 |

ICU collation alone supplies 1,115,714 read-only bytes for XML/XPath. The sketch row is datasketches. The JSON row includes jiter. Three shared Parquet VARIANT packages add a further 574,652 code bytes and 56,498 read-only bytes when linked. These figures describe the present binary and do not predict the saving from a hypothetical family feature. [Per-package family accounting](footprint-1561-macos-attribution-family-dependencies.json).
