# Jobs skipped by a staging checkpoint

Apple M2 Max MacBook Pro, native macOS. This report uses GitHub Actions job metadata.

GitHub returned 83 `ci.yml` runs whose recorded head branch was `feat/spark-sql-staging`. All were manual dispatches. They cover 83 different staging commits and 88 attempts from 2026-11-01T03:21:55Z through 2026-12-08T14:12:55Z. All 13 jobs below were skipped in every attempt. The history therefore supplies no last staging SHA for any of them. [First run](https://github.com/mag1cfrog/delta-arrow-reader/actions/runs/41268882510), [last run](https://github.com/mag1cfrog/delta-arrow-reader/actions/runs/48078766176), [complete run and job inventory](../fifth_order/stock_validation/actions/staging-actions.json.gz).

| Workflow job | Configured checks | Skipped attempts | Last staging commit that ran it |
| --- | --- | ---: | --- |
| `feature-tests` | Feature Tests (Direct API, DataFusion) | 88 | No recorded execution |
| `tooling-checks` | CI Tools | 88 | No recorded execution |
| `cli-checks` | CLI Source | 88 | No recorded execution |
| `checks` | Rust checks (Lints and Docs, Package) | 88 | No recorded execution |
| `release-approval` | Approve release checks | 88 | No recorded execution |
| `python-package` | Python Package | 88 | No recorded execution |
| `selective-read-fixtures` | Public Fixture Smoke | 88 | No recorded execution |
| `rust-docs` | Rust Documentation | 88 | No recorded execution |
| `platform-tests` | Platform Tests (macOS ARM64, Windows x64) | 88 | No recorded execution |
| `release-wheels` | Release Python Wheels | 88 | No recorded execution |
| `release-cli` | Release CLI binaries | 88 | No recorded execution |
| `release-cli-images` | Release CLI images and Go consumer | 88 | No recorded execution |
| `release-cli-record` | Record validated CLI artifacts | 88 | No recorded execution |

Detect Changes, the three Spark SQL platform jobs and the final CI result job have recorded executions. The most recent checkpoint ran at `2cfac794bf436abd6aa8a69a7fd3032bc2616f26`. The matrix labels in the table come from the workflow definition. Actions records one skipped placeholder for a matrix job that is never expanded.

## Proposed full dispatch

Add a `scope` choice to `workflow_dispatch` with `spark` as the default and `all` as the second value. For `all`, Detect Changes can select the code, CLI, documentation, tooling, Python, fixture and Spark checks. Include the full-dispatch choice in the condition that requests release validation and in the final CI result check. This lets the release jobs use the existing approval and artifact dependencies. Use the selected staging commit as the source and the workspace package version already read by Detect Changes. The manual run can then exercise all jobs without needing a pull-request payload. [Workflow used for this review](https://github.com/mag1cfrog/delta-arrow-reader/blob/62d0037909a9e91f64479c534fee3f4d768d9895/.github/workflows/ci.yml).
