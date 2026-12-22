# Inside the shared Parquet engine

[ClickBench review](../../../architecture/clickbench-shared-execution-review-2026-12-22.md) ·
[First-use and repeated calls](../first-use/README.md) ·
[Scored parent of the diagnostic](../ordered-ranges/README.md) ·
[Offline analysis](../../../../benchmarks/traditional_analytics/query_surface/overall_workload/operator_trace.py)

**Inspect the shared value path first.** For Q10 the copy routine under
range scanning accounted for 2,986 ms of a 3,199 ms engine call. Q05 and
Q18 also spent substantial time in that routine. For Q01 the dominant
work was preparing values for measures and expressions. Q21 needs a
different investigation into gathering and building joins.

All 15 answers matched. The diagnostic covers the six largest TPC-H
engine observations on the ordered-ranges parent and the largest verified
case in each other family. Each ran once in the separate instrumented
build. These are selected cases with extra timers. They cannot establish
a whole-workload percentage, speedup, regression or pass decision. On
the later scored first-use build, these same 15 represented 14.348 s
of 27.974 s of engine time. Q03 overtook Q07 in that run. Keep the
original selection fixed.

## Disjoint engine time across 15 diagnostic requests

The [case clocks](diagnostic-cases.csv) sum to **16,115.238 ms**.
The first two numeric columns include each instant once. The last
column counts any time that category was active on at least one thread,
including overlap. Never add the last column. All percentages use the
unrounded sum of these 15 engine clocks.

| Innermost recorded work | Exclusive ms | Share | Active ms |
| --- | ---: | ---: | ---: |
| Concurrent categories | 5096.99 | 31.63% | — |
| Value handling | 4842.17 | 30.05% | 5708.93 |
| Selection and gathering | 1474.36 | 9.15% | 1979.43 |
| Join build | 1199.16 | 7.44% | 1204.12 |
| Batch and key binding | 1079.38 | 6.70% | 3996.13 |
| Join probe | 626.75 | 3.89% | 1059.47 |
| Index and set operations | 624.64 | 3.88% | 1451.85 |
| Parquet batches and decode | 348.36 | 2.16% | 1294.41 |
| Dispatch or unclassified | 253.92 | 1.58% | — |
| Measures | 145.43 | 0.90% | 1796.96 |
| Join output | 106.55 | 0.66% | 1380.92 |
| Expressions and masks | 91.56 | 0.57% | 1936.40 |
| Other aggregation | 62.26 | 0.39% | 76.53 |
| Ordering | 38.19 | 0.24% | 319.00 |
| Window | 34.44 | 0.21% | 34.44 |
| Arrow intake | 26.58 | 0.16% | 121.89 |
| Certification | 22.57 | 0.14% | 22.57 |
| Read calls and buffers | 15.81 | 0.10% | 62.33 |
| Input validation | 15.51 | 0.10% | 151.96 |
| Source and ranges | 10.29 | 0.06% | 39.88 |
| Result ownership | 0.32 | 0.00% | 0.32 |
| **Total** | **16115.24** | **100%** | — |

- The [per-request stages](diagnostic-stages.csv) reconcile to each
  reported engine nanosecond. On each thread, a nested child takes time
  away from its parent. Same-category overlaps across threads contribute
  once. Two or more different named categories active together contribute
  to the concurrent row. When only general dispatch or uninstrumented
  work is visible, the time stays unclassified. That residual can include
  work, wait, allocation and instrumentation overhead.
- [Per-thread work](diagnostic-owners.csv) sums each named scope's own
  elapsed time across threads, excluding its children. It can exceed wall
  time. It is unsuitable as a CPU or queue-wait measure. The label
  `group.visit` includes a shared key index used by multiple operators.
  `payload.copy` includes traversal, validation and output construction.
  `parquet.decode` covers the reader's batch call after subtracting named
  children. Read spans cannot distinguish page cache from storage.
- [Callers](diagnostic-callers.csv) attribute the same self time of four
  common routines to the nearest recorded parent, looking through
  `keys.prepare` and `batch.bind`. [Path observations](reach.csv)
  show which named scopes were entered and the counters recorded by
  the existing certificates. A zero in a staged-payload counter cannot
  establish zero total payload bytes.

## Per request

All times are in milliseconds. The two largest active categories can
overlap. The row number is the one-based position in the frozen 111.

| Row | Case | Engine | Largest active category | Next active category |
| ---: | --- | ---: | --- | --- |
| 31 | `lookup_hot` | 26.8 | Parquet batches and decode 24.7 | Arrow intake 2.0 |
| 38 | `exception_union` | 227.1 | Value handling 68.7 | Parquet batches and decode 45.2 |
| 46 | `text_int` | 345.3 | Index and set operations 303.3 | Measures 31.3 |
| 57 | `star_group` | 542.8 | Join output 446.9 | Selection and gathering 353.0 |
| 65 | `latest_per_user` | 40.6 | Window 34.4 | Ordering 2.4 |
| 66 | `text_search` | 29.6 | Parquet batches and decode 19.6 | Arrow intake 11.1 |
| 79 | `scan_32` | 419.3 | Measures 358.9 | Parquet batches and decode 313.8 |
| 81 | `top_32` | 541.2 | Parquet batches and decode 466.9 | Ordering 283.3 |
| 85 | `high_distinct` | 178.3 | Index and set operations 174.8 | Parquet batches and decode 18.3 |
| 90 | `q01` | 3362.2 | Batch and key binding 3316.0 | Expressions and masks 1570.1 |
| 94 | `q05` | 1468.6 | Value handling 1081.2 | Selection and gathering 155.8 |
| 96 | `q07` | 1053.0 | Join output 842.0 | Value handling 700.9 |
| 99 | `q10` | 3198.7 | Value handling 3045.3 | Parquet batches and decode 78.9 |
| 107 | `q18` | 1286.0 | Value handling 467.0 | Batch and key binding 304.8 |
| 110 | `q21` | 3395.7 | Selection and gathering 1266.7 | Join build 1129.7 |

## What the evidence supports

1. **Selected values.** The nearest named parent of `payload.copy` was
   `scan.compat_ranges` for 2,986 ms on Q10 and 995 ms on Q05, and
   `scan.stream` for 434 ms on Q18. On Q10 `payload.decimal` itself
   accounts for just 6 ms. It measures the specialized copy attempt,
   excluding the general work after a decline. Identify the actual
   physical wrappers on separate, ordinary fixtures. Test one checked
   column binding for both selection and later key preparation. These
   timers alone do not identify the field or prove why a path declined.
2. **Expression and reduction inputs.** Q01 spent 5,550 thread-ms in
   `keys.leaf` beneath measures and 3,304 beneath expressions. This
   routine serves values as well as keys. Test a typed, validity-aware
   decimal owner before considering changes to hashing. Retain exact
   arithmetic and defer errors on still-unobserved coefficients.
3. **Join gathering and build.** Q21 spent 943 thread-ms in
   `gather.column` under join output. The separate build total includes
   507 thread-ms in extremum construction and 409 in sealing. Investigate
   chunk-location reuse and how much right-hand state must be detached.
   Preserve the encounter-order fix, residual ON tests, ties and NULLs.
4. **Computed measures over matches.** The position-aware aggregate
   consumed zero direct rows in the six probed captures. In the star
   join and Q07, join output was active for 447 and 842 ms respectively.
   Test reusing match positions for supported projections only after
   accounting for the shared value work. An ordinary aggregate above
   an ineligible join remains correct.
5. **Distinct and grouped keys.** On `text_int` and `high_distinct`
   the shared index was active for 303 and 175 ms. Check exact domain
   identity, repeated lookups and complete-key reduction. The old
   winner-only DISTINCT rule applies to neither case.
6. **Reading and ordering.** The 32-column Top-K spent 467 ms with
   Parquet batches or decode active and 283 ms with ordering active.
   Determine whether selection can legally move before payload decoding
   on wide input. Keep strict hidden-value and source-generation checks.
   The wide scan's 359 ms of measure activity overlaps 314 ms of reading
   and decode work. A global increase in worker count has no support
   from this trace.

## Native preparation and public collection

The 15 calls also contain **19.003 ms outside the engine** in public
collection. Of that, 6.880 ms falls outside the native collection method.
Within that method, exclusive footer work took 2.913 ms, pool creation
2.757 ms, binding 1.466 ms, lowering 0.771 ms, source resolution
0.495 ms and file open calls 0.479 ms. The raw table keeps the other
components, including source-generation checks. Later report assembly
can be inside the caller residual. Do not add that time again. SQL
declaration, context construction and export have separate clocks in
the [first-use analysis](../first-use/README.md#diagnostic-on-the-parent).

## Verification and replay

The diagnostic-only revision was `bcf782e84049c7bf40a5e31521b5a40393f6c77f`
based on `427d9dcc6`. No diagnostic changes enter the release wheel.
The local capture is retained separately. The capture process checked
for lost events, result parity, one exact engine interval, native
no-delegation fields, resource ceilings and the same input hashes.
Five sessions used four workers each. The captured calls include one
256 MiB case. All other calls used 2 GiB.

The offline reader validates the pinned completion receipt, its input
and program identities, the 15 trace and reply hashes, complete answers,
the original selection and enclosing clocks. The 2,222,784 native
events include setup and declaration spans outside the engine. Zero
length events contribute no duration. No score, timer, rival or query
is invoked by this analysis. With the original local evidence, use a
new nonsynced directory for `OUT`.

```sh
tools=benchmarks/traditional_analytics/query_surface/overall_workload
"$REFERENCE_PYTHON" -IB "$tools/operator_trace.py" "$PROFILE" "$ARCHIVE" \
    "$PROFILE/diagnostics/query-stages/capture" "$OUT"
```

[Offline tests](../../../../python/tests/test_query_surface_operator_trace.py)
cover mixed and identical concurrent categories, coincident nesting,
out-of-bounds workers, crossed spans, unmapped work, malformed clocks
and the exact portable totals. The [history](history.csv) and
[ordinary controls](controls.csv) are separate checks of reachability.
