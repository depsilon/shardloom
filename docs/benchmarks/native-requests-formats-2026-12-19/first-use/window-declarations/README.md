# Typed window declarations and first collection

**Retain `86a8fa39c` against [`67b7d7c11`](../thin-declarations/README.md).**
The full 489 workflows fell from 27.214734 to 26.274649 s, down
0.940085 s (3.45%). The first CLI request accounted for 0.571958 s of
that difference. The other 488 together improved by 0.368127 s. All
requests count in the decision. Total engine time rose 0.016643 s.

## What changed

* [Window factories](../../../../../python/src/shardloom/_window_expressions.py)
  retain partition and order columns, row bounds, functions and aliases
  that the caller already supplied. The [frame binder](../../../../../python/src/shardloom/_connected.py)
  sends proven declarations to the existing Rust relation. Repeated
  calls with different output aliases share a window. Raw SQL, replaced
  clauses without their operands and unsupported forms keep SQL binding.
* [Rust name resolution](../../../../../shardloom-cli/src/sql_native_relational_typed.rs)
  now checks pass-through fields, partition keys, order and arguments
  before pruning. Previously an outer projection could hide an invalid
  pass-through field. The binder, read hints and pruning now use the
  same [window dependencies](../../../../../shardloom-cli/src/sql_native_relational_pruning.rs).
  The typed and SQL declarations share the Vortex operators.
* File and source arguments stay with the shared input owner. A plain
  action no longer loads catalog, mapping or stage helpers it does not
  need. Requests submitted as external mappings are still validated
  before looking up cached plans.

Each input's 47 DataFrame shapes required 58 SQL declarations instead
of 62. The four window shapes used typed operands. The
[declaration check](../verify_declarations.py) pins all 28 new structures
and reproduces the earlier 343 fingerprints when those private operands
are removed. The number of classes initialized in 18 paired installed
checks stayed the same. Through the first binding, top-level DataFrame
examples loaded 8,318 fewer bytes of Python source. Top-level SQL
examples loaded 16,930 fewer. These counts cover scan plus sum, join
plus grouping and top-K, without executing a query. Plan fields, source
references, client reuse and same-frame plan reuse matched. These
checks do not measure the benefit to an installed application.

## Decision in seconds

Public collection includes engine execution and other work. The complete
workflow adds setup, public collection and delivery once. Differences
use unrounded observations.

| Clock | Parent | Candidate | Change | Faster of 489 |
| --- | ---: | ---: | ---: | ---: |
| Setup and declaration | 9.948083 | 9.946995 | -0.001088 | 328 |
| Engine execution | 13.115729 | 13.132372 | +0.016643 | 295 |
| Other work inside `collect()` | 4.091198 | 3.136592 | -0.954607 | 485 |
| Public `collect()` | 17.206928 | 16.268963 | -0.937964 | 450 |
| Result delivery | 0.059723 | 0.058690 | -0.001033 | 292 |
| Complete workflow | 27.214734 | 26.274649 | -0.940085 | 445 |

| Requests | Engine change | Workflow change | Faster workflows |
| --- | ---: | ---: | ---: |
| Matched files (318) | -0.002350 | -0.245503 | 289 |
| Prepared Vortex (159) | +0.023652 | -0.118157 | 145 |
| Interface controls (12) | -0.004660 | -0.576425 | 11 |

The following groups overlap the populations above.

* Of 459 DataFrame calls, 421 improved end to end. Their total setup
  rose 0.008175 s while median setup fell from 20.931 to 20.764 ms.
  Other work in collection fell for 458 calls by a combined 0.391532 s
  across all 459. Workflow fell 0.361848 s in total.
* All 39 DataFrame window requests had slower setup (+0.044915 s) and
  faster collection (−0.152836 s). All 39 completed sooner. The 13
  Parquet cases saved 0.035303 s, the 13 IPC cases 0.037616 s and
  the 13 prepared Vortex cases 0.035009 s. The combined change and
  single pass cannot isolate the contribution of individual edits.
* The largest workflow increases were prepared Vortex top-K 792
  (+0.043431 s, mostly engine) and IPC right outer group 598
  (+0.022097 s, mostly setup). Preserve all slower cases.
* CLI join 795 was first in all eleven distinct original runs in
  [this series](../README.md). Time inside its public call outside the
  engine fell from 587.247 to 23.229 ms. Seven of the ten prior runs
  showed 571.737–613.632 ms on that first call. The other three
  showed 17.867–22.162 ms. Each of the three earlier executable
  digests occurs in both groups. The next two CLI controls use different
  queries and stayed between 11.377 and 16.696 ms across the eleven
  runs. Launch order, query and machine state are confounded. The cause
  remains unresolved. Do not credit this difference to the window change.

## Equal groups of 159

Seconds for the same logical tasks. The 12 additional controls are
separate. The saved Polars Parquet column has no engine-only clock.
The prepared inputs exclude ingest. Delivery includes the required
result representation for each adapter.

| Clock | Polars Parquet | ShardLoom Parquet | ShardLoom IPC | ShardLoom CSV | ShardLoom ORC | ShardLoom Avro | ShardLoom direct Vortex | ShardLoom prepared Vortex |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Setup and declaration | 0.052 | 3.271 | 3.302 | 3.277 | 3.277 | 3.284 | 3.265 | 3.279 |
| Engine execution | Unavailable | 3.999 | 3.799 | 10.383 | 7.296 | 29.174 | 5.311 | 5.317 |
| Other work inside `collect()` | Unavailable | 1.163 | 0.919 | 56.786 | 0.932 | 0.924 | 0.992 | 0.993 |
| **Public `collect()`** | **2.043** | **5.162** | **4.718** | **67.169** | **8.228** | **30.098** | **6.303** | **6.310** |
| Result delivery | 7.032 | 0.017 | 0.017 | 0.018 | 0.017 | 0.018 | 0.021 | 0.021 |
| **Complete workflow** | **9.126** | **8.450** | **8.037** | **70.464** | **11.522** | **33.400** | **9.590** | **9.610** |

## Verification

The [receipt](runs.json) links 489 reused parent observations to one
isolated candidate pass of 489 original and 636 additional requests.
Both native binaries changed. The CLI and extension came from
`c5c00e7c8`, built offline in the locked release profile. From there
to `86a8fa39c` only Python code, tests, the reference generator and
documentation changed. Release commands, native linkage, adapter code,
timers and all 992 dependency files from 41 artifacts matched. Each
request ran once in a new process on an Apple M5, arm64 macOS, CPython
3.13.13 with two workers, a 2 GiB grant and a 120 s timeout. No timing
hooks, retries, bytecode in the source package or new Polars calls.
Preparation and independent readback were separate from query timing.

All 1,125 requests passed without fallback. The 159 answer groups
matched on every input. Each of join, top-K and window matched all
121 common work fields across five entry points. Direct Vortex 794
returned 31 rows. Keep the earlier failures on 789 and 792. Local
checks included 210 surface controls, 212 format checks, 645 installed
wheel tests with no skips, 3,436 workspace tests, 1,406 release-feature
CLI tests, formatting and Clippy. The installed and source tests use
different discovery and optional dependencies. The source core shard
reported 81 skips. The separate package dry run used a clean virtual
environment and skipped Conda.

Reproduce the table, first CLI observations and all slower clocks
offline. A full result and resource replay also requires the local
request archives.

```sh
python3 -IB docs/benchmarks/native-requests-formats-2026-12-19/first-use/verify_first_use.py --window-declarations --regressions
```
