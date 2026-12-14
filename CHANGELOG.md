# Changelog

## Unreleased

## [0.9.3](https://github.com/mag1cfrog/delta-arrow-reader/compare/v0.9.2...v0.9.3) - 2026-12-14

### Documentation

- lead the README with the Databricks login and scripting story ([#1260](https://github.com/mag1cfrog/delta-arrow-reader/pull/1260))

### Fixed

- let Delta Kernel read empty projections directly ([#1928](https://github.com/mag1cfrog/delta-arrow-reader/pull/1928))
- use object_store for s3-prefixed bucket keys ([#1926](https://github.com/mag1cfrog/delta-arrow-reader/pull/1926))
- retain actionable SQL planning diagnostics ([#597](https://github.com/mag1cfrog/delta-arrow-reader/pull/597))

### Maintenance

- upgrade Delta Kernel to 0.31, DataFusion to 56 and Arrow to 60 ([#1919](https://github.com/mag1cfrog/delta-arrow-reader/pull/1919))

## [0.9.2](https://github.com/mag1cfrog/delta-arrow-reader/compare/v0.9.1...v0.9.2) - 2026-10-30

### Added

- *(cli)* read Hive and Glue foreign Delta tables ([#592](https://github.com/mag1cfrog/delta-arrow-reader/pull/592))
- read UC materialized views and streaming tables ([#590](https://github.com/mag1cfrog/delta-arrow-reader/pull/590))
- read catalog-managed Delta snapshots ([#588](https://github.com/mag1cfrog/delta-arrow-reader/pull/588))

### Documentation

- highlight Databricks login reuse and CLI onboarding ([#595](https://github.com/mag1cfrog/delta-arrow-reader/pull/595))

### Fixed

- preserve error context across reader, Python, and CLI ([#594](https://github.com/mag1cfrog/delta-arrow-reader/pull/594))
- preserve actionable Unity Catalog request errors ([#586](https://github.com/mag1cfrog/delta-arrow-reader/pull/586))
- preserve reader causes in SQL diagnostics ([#584](https://github.com/mag1cfrog/delta-arrow-reader/pull/584))
- align Parquet field nullability with Delta schema ([#581](https://github.com/mag1cfrog/delta-arrow-reader/pull/581))

## [0.9.1](https://github.com/mag1cfrog/delta-arrow-reader/compare/v0.9.0...v0.9.1) - 2026-10-29

### Documentation

- require the first available split PyPI release ([#578](https://github.com/mag1cfrog/delta-arrow-reader/pull/578))

### Fixed

- Package the Python API and CLI wheels with PyPA's standard wheel packager.
  This fixes the archive format rejected by PyPI during the 0.9.0 upload.

## [0.9.0](https://github.com/mag1cfrog/delta-arrow-reader/compare/v0.8.0...v0.9.0) - 2026-10-29

### Added

- install the packaged CLI as dar ([#576](https://github.com/mag1cfrog/delta-arrow-reader/pull/576))
- distribute smaller Python and CLI wheels separately

### Package names and upgrading from 0.8

Starting with 0.9.1 on PyPI, `delta-arrow-reader` installs the `dar` command.
The Python API is published as `delta-arrow-reader-py`; its import remains `delta_arrow_reader`.
Update Python project dependencies to the new package name. In an existing pip
environment, uninstall the old combined package before installing the new ones.
For CLI scripts, replace the `delta-arrow-reader` command with `dar`.
CLI arguments are unchanged. See the
[upgrade instructions](https://mag1cfrog.github.io/delta-arrow-reader/installation/#upgrade-from-0-8).

## [0.8.0](https://github.com/mag1cfrog/delta-arrow-reader/compare/v0.7.0...v0.8.0) - 2026-10-28

### Command line

- Run read-only SQL with `dar query`, including aggregates and joins across named
  Delta snapshots. Queries execute locally through DataFusion.
  [SQL workflows](https://mag1cfrog.github.io/delta-arrow-reader/cli-workflows/).
- Preview rows as typed JSON with `dar preview`. Use `inspect --view summary`
  to find a snapshot version or selected column types without printing the full schema.
  [CLI quickstart](https://mag1cfrog.github.io/delta-arrow-reader/cli-quickstart/).
- Save complete Arrow or typed JSON results with `--output`. Add `--manifest`
  when you need to record sources and options for replay.
  [Save and read results](https://mag1cfrog.github.io/delta-arrow-reader/cli-results/).
- Read `uc://catalog.schema.table` through an existing Databricks CLI profile,
  with renewable storage credentials. Unity Catalog tables can participate in
  local SQL queries and joins with direct-storage tables.
  [Unity Catalog guide](https://mag1cfrog.github.io/delta-arrow-reader/unity-catalog/).
- Select cloud credential sources explicitly, including provisioned JSON and
  env files.
  [Connect to storage](https://mag1cfrog.github.io/delta-arrow-reader/cli-storage/).
- Discover installed commands, input/output schemas, and authorization options
  offline with `dar capabilities`. Request individual fields or types as needed.
  [Discovery reference](https://mag1cfrog.github.io/delta-arrow-reader/reference/cli-discovery/).
- Inspect logical or physical query plans with `dar explain`. Control command
  deadlines, SQL memory, and optional disk spilling with explicit budgets.
  [Query and plan options](https://mag1cfrog.github.io/delta-arrow-reader/cli/#query-a-snapshot).

### Python and Rust

- Forward Core tracing to Python's `delta_arrow_reader` logger. Reader exceptions
  now expose `reason` and `source_kind` alongside `phase` and `code`.
  [Python logging](https://mag1cfrog.github.io/delta-arrow-reader/python-api/logging/).
- Supply renewable S3, Azure, or GCS credentials in Rust with
  `DeltaTableBuilder::with_credential_provider`.
  [Credential providers](https://mag1cfrog.github.io/delta-arrow-reader/reference/storage-credentials/).
- Record Core operation outcomes and retain error causes across worker tasks,
  streaming reads, and DataFusion queries.
  [Tracing reference](https://mag1cfrog.github.io/delta-arrow-reader/reference/tracing/).

### Upgrading from 0.7

- CLI stderr uses text diagnostics by default. Scripts that parse stderr as JSON
  must add `--diagnostics=json` and handle versioned records. Failures use
  `format_version: 2` and `kind: "diagnostic"`, with no `message` field; use `code`
  and `reason` for classification. Successful commands also emit completion
  records, so stderr being nonempty does not mean failure.
  [Diagnostic and completion formats](https://mag1cfrog.github.io/delta-arrow-reader/reference/cli-diagnostics/).
- Handled Unix signals now return exit status 130 for SIGINT or 143 for SIGTERM.
  Supervisors that only check native signal termination, such as negative Python
  `returncode` values, must also recognize these statuses.
  [Cancellation](https://mag1cfrog.github.io/delta-arrow-reader/reference/cli-diagnostics/#threads-cancellation-and-signals).
- Applications with configured Python logging can now receive
  `delta_arrow_reader` records. Set that logger's level and handlers to control
  which messages reach your existing log output.
  [Logging configuration](https://mag1cfrog.github.io/delta-arrow-reader/python-api/logging/).
- `DeltaTableBuilder` no longer implements `UnwindSafe` or `RefUnwindSafe`,
  because it can hold application-supplied credential providers. If a
  `catch_unwind` closure captures a builder, move its construction inside the
  closure where possible. Captured custom providers also need an unwind-safety review.
- Rust code matching `DeltaReaderError` variants should handle
  `PredicateTypeMismatch` for scalar/column type mismatches and
  `ExecutionTaskFailed` for worker failures. Their `unsupported_predicate` and
  `cancelled` codes are retained; use `code()` when a category-level handler is enough.

[All changes since 0.7.0](https://github.com/mag1cfrog/delta-arrow-reader/compare/v0.7.0...v0.8.0).

## [0.7.0](https://github.com/mag1cfrog/delta-arrow-reader/compare/v0.6.2...v0.7.0) - 2026-10-15

### Python

- Read Delta tables as PyArrow batches or query them with SQL. Includes column
  selection, filters, snapshot refresh, and streaming results.
  [Quickstart](https://mag1cfrog.github.io/delta-arrow-reader/python/) and
  [API reference](https://mag1cfrog.github.io/delta-arrow-reader/python-api/).
- Python wheels include the native `delta-arrow-reader` command and support
  CPython 3.10+ on Linux x86_64, Windows x86_64, and macOS arm64.
  [Platform requirements](https://mag1cfrog.github.io/delta-arrow-reader/installation/#python).

### Command line

- Use `dar inspect` to view a table's schema and version, and `dar scan` to stream
  selected rows and columns as Arrow IPC. Supports filters and configurable
  resource limits. [CLI quickstart](https://mag1cfrog.github.io/delta-arrow-reader/cli-quickstart/).
- Run `dar` from standalone Linux amd64 or arm64 archives or container images.
  [Installation](https://mag1cfrog.github.io/delta-arrow-reader/installation/#cli-binaries-and-container-images).

### Selective reads

- Filtered S3 queries can now download selected values within Parquet pages.
  Automatic selection is enabled by default and uses the file layout and measured
  network conditions to choose when smaller reads are likely to be faster.
- Supports fixed-width numeric and decimal values, plus strings and binary
  values in supported file encodings.
  [Supported layouts and benchmarks](https://mag1cfrog.github.io/delta-arrow-reader/partial-page-reads/).

### Upgrading from 0.6

- Opening supported S3 tables now includes network sampling with a five-second
  budget, separate from metadata loading. Use `WarmupMode::None` or
  `WarmupMode::QueryPlanning` to skip sampling and partial-page reads.
  [Configuration](https://mag1cfrog.github.io/delta-arrow-reader/configuration/).
- `WarmupMode` includes a `Network` variant with configuration and no longer
  supports integer casts such as `mode as u8`. Code that stores modes as numbers
  must use an explicit mapping.

[All changes since 0.6.2](https://github.com/mag1cfrog/delta-arrow-reader/compare/v0.6.2...v0.7.0).

## [0.6.2](https://github.com/mag1cfrog/delta-arrow-reader/compare/v0.6.1...v0.6.2) - 2026-10-07

### Added

- simplify reading Delta batches ([#409](https://github.com/mag1cfrog/delta-arrow-reader/pull/409))
- show timing quartiles in benchmark reports ([#390](https://github.com/mag1cfrog/delta-arrow-reader/pull/390))
- replace Daft with Spark in the formal benchmark roster ([#377](https://github.com/mag1cfrog/delta-arrow-reader/pull/377))
- aggregate audited staged Q2/Q4 reports ([#371](https://github.com/mag1cfrog/delta-arrow-reader/pull/371))
- support staged production DV pairs ([#361](https://github.com/mag1cfrog/delta-arrow-reader/pull/361))
- add Parquet page byte controls for selective reads ([#359](https://github.com/mag1cfrog/delta-arrow-reader/pull/359))
- validate staged Q2/Q4 Delta workload pairs ([#358](https://github.com/mag1cfrog/delta-arrow-reader/pull/358))
- store benchmark references in compressed Parquet ([#351](https://github.com/mag1cfrog/delta-arrow-reader/pull/351))
- add paired wide file-organization benchmarks ([#349](https://github.com/mag1cfrog/delta-arrow-reader/pull/349))
- add large-workload query and reuse contracts ([#348](https://github.com/mag1cfrog/delta-arrow-reader/pull/348))
- add bounded selective-read scale ladders ([#347](https://github.com/mag1cfrog/delta-arrow-reader/pull/347))

### Documentation

- correct benchmark archive publication status ([#414](https://github.com/mag1cfrog/delta-arrow-reader/pull/414))
- make the documentation site user-facing ([#411](https://github.com/mag1cfrog/delta-arrow-reader/pull/411))
- add a short README quickstart ([#408](https://github.com/mag1cfrog/delta-arrow-reader/pull/408))
- simplify README and add selective-read results draft ([#406](https://github.com/mag1cfrog/delta-arrow-reader/pull/406))
- explain float row-group pruning without NaN counts ([#385](https://github.com/mag1cfrog/delta-arrow-reader/pull/385))
- qualify historical README performance claims ([#382](https://github.com/mag1cfrog/delta-arrow-reader/pull/382))
- define large-workload benchmark calibration ([#346](https://github.com/mag1cfrog/delta-arrow-reader/pull/346))
- expand selective-read benchmarks to five readers ([#331](https://github.com/mag1cfrog/delta-arrow-reader/pull/331))
- freeze public selective-read benchmark protocol ([#325](https://github.com/mag1cfrog/delta-arrow-reader/pull/325))
- record verified upstream Parquet resolution
- record closure of stopped Spark issue backlog
- freeze Spark experiment and unblock core Python bindings

### Fixed

- normalize cloud table paths and clarify benchmark context ([#398](https://github.com/mag1cfrog/delta-arrow-reader/pull/398))
- collect benchmark diagnostics during exact validation ([#396](https://github.com/mag1cfrog/delta-arrow-reader/pull/396))
- reuse checksums across benchmark staging and execution ([#394](https://github.com/mag1cfrog/delta-arrow-reader/pull/394))
- reuse benchmark gates and validated metadata bindings ([#392](https://github.com/mag1cfrog/delta-arrow-reader/pull/392))
- combine selective-read diagnostics without extra storage reads ([#389](https://github.com/mag1cfrog/delta-arrow-reader/pull/389))
- reuse unchanged benchmark validation inputs ([#387](https://github.com/mag1cfrog/delta-arrow-reader/pull/387))
- validate data-file identity in both backends ([#383](https://github.com/mag1cfrog/delta-arrow-reader/pull/383))
- stage verified benchmark snapshots within the data budget ([#369](https://github.com/mag1cfrog/delta-arrow-reader/pull/369))
- bind formal execution conditions to archived fixtures ([#367](https://github.com/mag1cfrog/delta-arrow-reader/pull/367))
- allow staged formal production workloads ([#365](https://github.com/mag1cfrog/delta-arrow-reader/pull/365))
- count shared Q2 fixture bytes once ([#360](https://github.com/mag1cfrog/delta-arrow-reader/pull/360))

### Maintenance

- publish portable selective-read benchmark evidence ([#412](https://github.com/mag1cfrog/delta-arrow-reader/pull/412))

### Performance

- account for reclaimable cgroup file cache ([#384](https://github.com/mag1cfrog/delta-arrow-reader/pull/384))

## [0.6.1](https://github.com/mag1cfrog/delta-arrow-reader/compare/v0.6.0...v0.6.1) - 2026-09-25

### Documentation

- pin the compatible DataFusion installation major ([#242](https://github.com/mag1cfrog/delta-arrow-reader/pull/242))
- add Search Console verification and benchmark metadata
- add Databricks server timings to selective S3 benchmark
- label Lakehouse RT benchmark comparisons as Beta
- clarify evidence and Beta context for selective S3 benchmark
- highlight selective S3 performance in the README
- refresh Delta reader benchmarks with auditable results
- publish an anonymized four-engine selective S3 case study

### Fixed

- honor Linux cgroup memory in automatic partition targets ([#239](https://github.com/mag1cfrog/delta-arrow-reader/pull/239))
- offload DataFusion scan planning to blocking pool ([#228](https://github.com/mag1cfrog/delta-arrow-reader/pull/228))
- validate execution capacities against Tokio limits ([#227](https://github.com/mag1cfrog/delta-arrow-reader/pull/227))
- report nested schema violations without panicking ([#224](https://github.com/mag1cfrog/delta-arrow-reader/pull/224))
- read legacy Parquet lists without panicking ([#221](https://github.com/mag1cfrog/delta-arrow-reader/pull/221))
- expose a valid execution partition for empty DataFusion scans ([#218](https://github.com/mag1cfrog/delta-arrow-reader/pull/218))
- separate streaming partition predicates from row filters ([#215](https://github.com/mag1cfrog/delta-arrow-reader/pull/215))
- prevent ordered scans from deadlocking under file-read limits ([#210](https://github.com/mag1cfrog/delta-arrow-reader/pull/210))
- preserve row counts for empty DV projections ([#201](https://github.com/mag1cfrog/delta-arrow-reader/pull/201))
- validate data-file URLs before Parquet reads ([#199](https://github.com/mag1cfrog/delta-arrow-reader/pull/199))
- preserve NaN matches in row-group pruning ([#198](https://github.com/mag1cfrog/delta-arrow-reader/pull/198)).
  The Direct backend may read extra row groups for float range and `!=` predicates
  without a usable zero NaN count; see [the pruning behavior](https://mag1cfrog.github.io/delta-arrow-reader/architecture/#floating-point-row-group-pruning).
- preserve INT96 timestamps across the full microsecond range ([#196](https://github.com/mag1cfrog/delta-arrow-reader/pull/196))
- preserve rows when Parquet statistics need type conversion ([#193](https://github.com/mag1cfrog/delta-arrow-reader/pull/193))

### Maintenance

- use rustls for Kernel HTTPS access ([#248](https://github.com/mag1cfrog/delta-arrow-reader/pull/248))

### Performance

- build deletion-vector Arrow masks directly ([#249](https://github.com/mag1cfrog/delta-arrow-reader/pull/249))
- compact dense deletion vector coordinates ([#236](https://github.com/mag1cfrog/delta-arrow-reader/pull/236))

## [0.6.0](https://github.com/mag1cfrog/delta-arrow-reader/compare/v0.5.3...v0.6.0) - 2026-08-30

### Added

- refresh loaded Delta tables and DataFusion providers without mutating active scans

### Changed

- [**breaking**] remove table-wide Parquet metadata warmup after production evaluation
- [**breaking**] configure table metadata warmup through one builder API

### Fixed

- let adaptive Parquet planning choose exact ranges after estimation

### Performance

- benchmark incremental Delta metadata refresh strategies

## [0.5.3](https://github.com/mag1cfrog/delta-arrow-reader/compare/v0.5.2...v0.5.3) - 2026-08-29

### Added

- add opt-in Parquet metadata preparation for faster repeated queries

### Fixed

- prevent tiny Parquet reads from distorting adaptive range planning

## [0.5.2](https://github.com/mag1cfrog/delta-arrow-reader/compare/v0.5.1...v0.5.2) - 2026-08-29

### Added

- add debug diagnostics for automatic Parquet range-plan decisions

## [0.5.1](https://github.com/mag1cfrog/delta-arrow-reader/compare/v0.5.0...v0.5.1) - 2026-08-29

### Fixed

- preserve adaptive Parquet range learning across DataFusion scans

## [0.5.0](https://github.com/mag1cfrog/delta-arrow-reader/compare/v0.4.2...v0.5.0) - 2026-08-29

### Fixed

- keep scan metric snapshots extensible
- stabilize Parquet range benchmark tests on Windows

### Performance

- validate adaptive Parquet range reads across transport conditions
- adapt Parquet range reads to observed transport costs
- preserve native Parquet multi-range reads ([#65](https://github.com/mag1cfrog/delta-arrow-reader/pull/65))

## [0.4.2](https://github.com/mag1cfrog/delta-arrow-reader/compare/v0.4.1...v0.4.2) - 2026-08-29

### Performance

- quantify Parquet page-index range-read savings
- reduce Parquet I/O by reading only pages selected by row filters
- quantify Parquet row-filter savings from predicate-only decoding
- speed up Parquet row filtering by limiting filter reads to predicate columns

## [0.4.1](https://github.com/mag1cfrog/delta-arrow-reader/compare/v0.4.0...v0.4.1) - 2026-08-28

### Documentation

- clarify Delta reader tradeoffs in the README
- explain Delta metadata caching and improve reader guides ([#50](https://github.com/mag1cfrog/delta-arrow-reader/pull/50))
- clarify lazy and eager metadata loading ([#49](https://github.com/mag1cfrog/delta-arrow-reader/pull/49))

### Performance

- reduce memory retained by eager Delta metadata caching

## [0.4.0](https://github.com/mag1cfrog/delta-arrow-reader/compare/v0.3.0...v0.4.0) - 2026-08-28

### Added

- expose eager Delta metadata cache lifecycle tracing
- add opt-in Delta metadata preloading for log-free query planning
- [**breaking**] simplify table loading with explicit async methods

### Changed

- separate Parquet schema alignment from direct file reading
- [**breaking**] make reader APIs easier to understand ([#24](https://github.com/mag1cfrog/delta-arrow-reader/pull/24))
- [**breaking**] simplify Parquet reader backend selection
- organize reader modules ([#21](https://github.com/mag1cfrog/delta-arrow-reader/pull/21))
- [**breaking**] require Rust 1.94 and make release cache read-only ([#19](https://github.com/mag1cfrog/delta-arrow-reader/pull/19))

### Documentation

- quantify eager metadata caching performance and memory tradeoffs
- explain eager Delta scan metadata initialization
- compare Delta reader performance and tradeoffs
- make the README easier for new users
- organize benchmark and documentation files
- publish shared user guides on docs.rs
- add a standalone Delta Arrow Reader site
- publish reproducible reader benchmark results

### Maintenance

- organize release changelog sections

## [0.3.0](https://github.com/mag1cfrog/delta-arrow-reader/compare/v0.2.0...v0.3.0) - 2026-08-12

### Added

- add configurable file repartitioning ([#16](https://github.com/mag1cfrog/delta-arrow-reader/pull/16))
- speed up large Parquet scans with intra-file parallelism

### Other

- explain intra-file repartitioning flow
- enforce strict Rust quality checks ([#14](https://github.com/mag1cfrog/delta-arrow-reader/pull/14))

## 0.2.0 - 2026-08-11

- Allow DataFusion consumers to disable string and binary view arrays while keeping them enabled by default.

## 0.1.3 - 2026-08-11

- Decode DataFusion string and binary columns directly into Arrow view arrays and dictionary-encode string and binary partition columns.

## 0.1.2 - 2026-08-11

- Add staged snapshot loading for protocol checks before Arrow schema conversion.
- Expose protocol and shared metrics identity needed by downstream integrations.
- Preserve planning and object-store diagnostic context across DataFusion tasks.

## 0.1.1 - 2026-08-10

- Preserve the extracted reader's independent scan, partition, and prefetch bounds.

## 0.1.0 - 2026-08-10

- Add the read-only direct Delta Lake to Arrow streaming API.
- Add NativeAsync and OfficialKernel data-file reader backends.
- Add projections, predicates, deletion vectors, bounded scheduling, and scan metrics.
- Add the optional DataFusion provider, registration, filtering, execution, and metrics API.
