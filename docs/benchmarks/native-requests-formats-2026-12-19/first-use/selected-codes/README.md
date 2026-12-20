# Checking selected Vortex dictionary codes

**Retain `798224294` against the [window build](../window-declarations/README.md)
at `86a8fa39c`.** All 1,125 native answers passed. On the original 489,
engine time fell 0.037684 s and complete workflow fell 0.090881 s
(0.35%). The [named join trial](../join-declarations/README.md)
remains a separate, rejected observation.

## Which work disappeared

A discarded column still owes a validity check. A duplicate selected
code in the same dictionary cannot introduce another label. The
[shared validator](../../../../../shardloom-vortex/src/local_primitives/native_payload_validation_dictionary.rs)
now reads checked integer positions or visits resident Vortex packed
blocks and passes just the referenced labels to the existing view
validator. The join, group and window still see their original row
order and multiplicity. Public entry points and Python source did
not change.

The [match fixture](../../../../../shardloom-vortex/src/local_primitives/native_relational_match_coverage_tests.rs)
selected 8,037 positions from 8,192 rows in both forward and reverse
order. It previously gathered 8,037 codes per selection. It now
gathers none and checks 129 referenced labels. The fixture measures
work directly. The timed run has no extra counters and cannot say
how often the proof applied to any particular request.

- Vortex 0.93 owns `Dict`, `Shared`, `VarBinView` and unpacking. The
  [reference set](../../../../../shardloom-vortex/src/local_primitives/native_payload_dictionary_codes.rs)
  uses 128 stack bytes for up to 1,024 labels. A packed selection
  adds a 1 KiB position mask for at most 8,192 source rows. The proof
  expires at the end of the call. No values or positions are cached.
- Larger domains, sparse packed requests, unsupported layouts and
  unresolved all-null selections keep their prior Vortex checks.
  Unknown validity cannot authorize a skipped provider. A failed
  text proof returns to the ordered validator for the original error.
  Invalid live codes fail before domain access.
- [Tests](../../../../../shardloom-vortex/src/local_primitives/native_payload_validation_dictionary_tests.rs)
  cover slice offsets, repeated positions, numeric bounds, nulls,
  pressure, cancellation, changed owners and the first selected error.

## Original requests

Seconds, with each request and each interface control counted once.
Collection includes engine execution. The decision uses the sum of
setup, public collection and result delivery.

| Clock | Parent | Candidate | Change | Faster of 489 |
| --- | ---: | ---: | ---: | ---: |
| Setup and declaration | 9.946995 | 9.905389 | -0.041606 | 232 |
| Engine execution | 13.132372 | 13.094688 | -0.037684 | 302 |
| Other work inside `collect()` | 3.136592 | 3.125825 | -0.010767 | 282 |
| Public `collect()` | 16.268963 | 16.220512 | -0.048451 | 273 |
| Result delivery | 0.058690 | 0.057867 | -0.000823 | 323 |
| Complete workflow | 26.274649 | 26.183768 | -0.090881 | 247 |

| Requests | Engine change | Workflow change | Faster workflows |
| --- | ---: | ---: | ---: |
| Matched files (318) | -0.011790 | -0.055419 | 153 |
| Prepared Vortex (159) | -0.025588 | -0.034173 | 86 |
| Interface controls (12) | -0.000306 | -0.001289 | 8 |

Of 459 DataFrame requests, 217 had lower setup time. The median
changed from 20.764 to 20.742 ms. The median paired setup change
was +0.010 ms. The 41.606 ms aggregate setup reduction across 489
cannot be assigned to this native validation change. CLI time inside
collection outside execution for 795, 799 and 803 was 22.795, 16.385
and 16.365 ms. The preceding retained build recorded 23.229, 16.311
and 16.696 ms. The first launch stays in both totals.

## Same joins, different input files

| Engine seconds | Window build | Selected codes | Change | Faster |
| --- | ---: | ---: | ---: | ---: |
| Prepared Vortex, 34 joins | 2.527500 | 2.510957 | −0.016543 | 15 |
| Direct Vortex, 34 joins | 2.521169 | 2.536764 | +0.015595 | 11 |
| Prepared 791 | 0.641802 | 0.624611 | −0.017191 | 1 |
| Direct 791 | 0.628946 | 0.629563 | +0.000617 | 0 |

Each 791 is already in its 34. Prepared 791 accounts for more than
the net reduction on prepared joins. Across all 159 direct requests,
engine time rose 0.021395 s. One observation per request supports
the workflow decision but cannot establish a repeatable time saving
for dictionary validation across layouts.

## Same 159 requests per input

| Clock | Polars Parquet | ShardLoom Parquet | ShardLoom IPC | ShardLoom CSV | ShardLoom ORC | ShardLoom Avro | ShardLoom direct Vortex | ShardLoom prepared Vortex |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Setup and declaration | 0.052 | 3.267 | 3.269 | 3.269 | 3.272 | 3.267 | 3.274 | 3.273 |
| Engine execution | Unavailable | 3.974 | 3.812 | 10.399 | 7.325 | 29.005 | 5.333 | 5.291 |
| Other work inside `collect()` | Unavailable | 1.158 | 0.916 | 55.834 | 0.930 | 0.919 | 0.992 | 0.990 |
| **Public `collect()`** | **2.043** | **5.132** | **4.729** | **66.233** | **8.255** | **29.924** | **6.325** | **6.281** |
| Result delivery | 7.032 | 0.017 | 0.017 | 0.018 | 0.017 | 0.017 | 0.021 | 0.021 |
| **Complete workflow** | **9.126** | **8.417** | **8.015** | **69.519** | **11.544** | **33.209** | **9.620** | **9.576** |

The four added inputs stay outside the 489 decision. Their 80 files
matched the retained parent byte for byte after independent readback.
The saved Polars comparison uses the same public requests on Parquet.
It provides no engine-only clock.

## Verification

The [receipt](runs.json) binds the measured source, both native
binaries, package inventory, controls, answers and archived observations.
The candidate ran once with two workers and a 2 GiB grant. It reused
the retained 489 control requests and saved Polars observations.
Preparation, builds, independent readback and audit ran separately.
All candidate results completed without external execution or fallback.

Local checks passed formatting, Clippy, 3,436 workspace tests, 5,283
Vortex tests (42 ignored), 1,406 CLI tests with the release features,
seven release checks, 645 installed-wheel tests without skips,
18 paired installed declarations, 560 cross-surface checks and
212 format controls. The source core suite started 1,010 tests
and reported 81 skips. The packaging dry run used a clean virtual
environment and skipped Conda.

Recompute the tables, every slower original request clock, the two
join cohorts and CLI history from the compact records. Full answer
and resource replay uses the local archives.

```sh
python3 -IB docs/benchmarks/native-requests-formats-2026-12-19/first-use/verify_first_use.py --selected-codes --regressions
```
