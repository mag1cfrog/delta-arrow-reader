# Checked calendar conversion attribution (#1409)

MacBook Pro Mac14,6, Apple M2 Max, 32 GiB, macOS 26.7.3 (25G342).

Three operations account for the ordinary work still present in the
checked conversion. The named-zone route writes and reads a fallible
projection result on ordinary rows. It also resolves the Los Angeles
offset for each valid timestamp. The fixed-offset route collects
fallible results even when every valid value takes the direct offset
addition. The six cases have no native reference in this harness.

## Calendar projection

The sampled projection took 19.938 to 29.330 ns per call after empty
clock calibration. For FROM_UTC_TIMESTAMP and CONVERT_TIMEZONE it
projects into Los Angeles and includes the named offset lookup.
TO_UTC_TIMESTAMP projects into UTC and resolves Los Angeles later.

In the sealed release, `project_local` writes the success tag at the
start of its result buffer even on the in-range route. The classic and
nonclassic callers load that word, compare it to `0x13` and branch
before decoding the optional projected datetime. The execution error
check occurs only when the local calendar result is beyond Chrono.
The measured projection includes date construction, offset lookup
and checked addition. The clock does not isolate the cost of the
result tag alone. A paired trial can move the error check to the
callers' existing boundary branch and test the ordinary path.

## Named zone lookup

The Los Angeles UTC offset lookup took 20.919 to 22.081 ns per sampled
call. Resolving the local wall clock in the opposite direction took
8.053 to 8.083 ns per sampled call. Both clocks exceeded their floors.
The conversion resolves the literal zones once per batch. The
ordinary loop calls Chrono's named-zone lookup on each valid row.
All valid fixture timestamps occupy one date. Reusing an offset
within certified transition bounds can reduce this repeated work.
Rows in a gap or overlap need the existing resolver.

## Fixed-offset collection

The fixed-offset collection took 3.182 to 5.162 ns per input row,
or 91 to 97 percent of the conversion clock. No calendar projection
ran in the fixed-offset fixture. The ordinary loop checks the
Chrono margin and emits `Ok(Some(tick + offset))`. It consumes the
same iterator that propagates out-of-range conversion results.
A trial can keep that iterator for exceptional batches and use an
infallible array operation for batches within the guard.

## Apple Silicon, native macOS batch clocks

Batch clocks are ns per input row. Each row count is per retained
query. The classic lazy expression compacts away NULL timestamps
before passing values to this loop. The shift adapters pass the
full array and handle NULLs in the loop.

| Statement | ANSI | Conversion | Collection | Collection floor | Rows entering collection |
| --- | --- | ---: | ---: | ---: | ---: |
| `convert_timezone.los_angeles` | off | 89.972 | 89.866 | 1.932 | 937,500 |
| `convert_timezone.los_angeles` | on | 89.300 | 89.193 | 1.286 | 937,500 |
| `from_utc_timestamp.los_angeles` | off | 69.106 | 68.590 | 1.507 | 1,000,000 |
| `from_utc_timestamp.los_angeles` | on | 69.527 | 69.010 | 1.342 | 1,000,000 |
| `to_utc_timestamp.los_angeles` | off | 75.490 | 74.967 | 1.586 | 1,000,000 |
| `to_utc_timestamp.los_angeles` | on | 74.948 | 74.427 | 1.570 | 1,000,000 |
| `convert_timezone.offset` | off | 3.292 | 3.182 | 0.109 | 937,500 |
| `convert_timezone.offset` | on | 3.299 | 3.191 | 0.080 | 937,500 |
| `to_utc_timestamp.offset` | off | 5.684 | 5.161 | 0.084 | 1,000,000 |
| `to_utc_timestamp.offset` | on | 5.684 | 5.162 | 0.068 | 1,000,000 |
| `from_utc_timestamp.offset` | off | 5.676 | 5.155 | 0.140 | 1,000,000 |
| `from_utc_timestamp.offset` | on | 5.680 | 5.160 | 0.014 | 1,000,000 |

## Apple Silicon, native macOS sampled clocks

The adjusted column subtracts each retained query's empty timer
cost before taking medians. Projection and lookup samples use
different timestamp residues. The clocks have different units
from the batch table and cover nested work.

| Statement | ANSI | Phase | Calls | Raw ns | Empty clock ns | Adjusted ns | A/A floor ns |
| --- | --- | --- | ---: | ---: | ---: | ---: | ---: |
| `convert_timezone.los_angeles` | off | Calendar projection | 3,761 | 47.841 | 18.399 | 29.330 | 1.090 |
| `convert_timezone.los_angeles` | off | Los Angeles UTC offset | 3,665 | 39.414 | 18.399 | 21.141 | 0.460 |
| `convert_timezone.los_angeles` | on | Calendar projection | 3,761 | 47.472 | 18.312 | 28.926 | 1.026 |
| `convert_timezone.los_angeles` | on | Los Angeles UTC offset | 3,665 | 39.291 | 18.312 | 20.919 | 0.442 |
| `from_utc_timestamp.los_angeles` | off | Calendar projection | 3,761 | 47.049 | 18.653 | 28.482 | 1.379 |
| `from_utc_timestamp.los_angeles` | off | Los Angeles UTC offset | 3,665 | 40.529 | 18.653 | 21.985 | 1.725 |
| `from_utc_timestamp.los_angeles` | on | Calendar projection | 3,761 | 47.084 | 18.733 | 28.372 | 1.285 |
| `from_utc_timestamp.los_angeles` | on | Los Angeles UTC offset | 3,665 | 40.972 | 18.733 | 22.081 | 0.509 |
| `to_utc_timestamp.los_angeles` | off | Calendar projection | 3,761 | 37.785 | 17.816 | 19.938 | 0.659 |
| `to_utc_timestamp.los_angeles` | off | Los Angeles local resolution | 3,665 | 25.881 | 17.816 | 8.053 | 0.783 |
| `to_utc_timestamp.los_angeles` | on | Calendar projection | 3,761 | 37.739 | 17.817 | 19.952 | 0.566 |
| `to_utc_timestamp.los_angeles` | on | Los Angeles local resolution | 3,665 | 25.832 | 17.817 | 8.083 | 0.645 |

## Validation and reproduction

The [protocol](../macos_rounds/1409-calendar-conversion-profile.md)
was committed at `2397436c`. The [preflight](time-conversions-1409-macos-calendar-profile-preflight.json)
matched all one million rows and the executed types for both ANSI
modes of every statement with the sealed #1609 reference. The
instrumented source is `be8ef627`, before the #1610 UTC-to-NTZ change.
That change affects the caller's timestamp coercion. Normalized
instructions of the linked projection, local resolver, classic and
nonclassic conversion routines match across the two plain #1610
releases, with 107, 122, 201 and 199 instructions respectively.

The [raw archive](time-conversions-1409-macos-calendar-profile-samples.jsonl.gz) contains 216 successful
processes, 1,944 retained query and projection pairs, and their
phase snapshots. The [phase summary](time-conversions-1409-macos-calendar-profile-phases.json) records the
raw and calibrated clocks, call counts and A/A floors. The Mac stayed
on mains power in High Power mode with sleep prevented and verified
user-interactive QoS on the benchmark threads.
