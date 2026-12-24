# Schedule independent source ranges before ordered replay

[Full timing tables](timings.md) · [Case clocks](cases.csv) ·
[Build and source identities](environment.json) ·
[Replay instructions](../../../../benchmarks/traditional_analytics/query_surface/overall_workload/README.md)

**Retain `dcf3c4204`.** All 444 answers verified. The 111 Parquet
workflows used 115.990 ms less than the [repeated demand build](../repeated-file-demand/README.md).
Parquet engine time fell by 120.977 ms. ORC and IPC also improved.
Direct Vortex took 238.675 ms more from SQL through Arrow. Its file
scans do not use this reader admission. These are single observations.

| Input | Prior engine, s | Current engine, s | Prior SQL through Arrow, s | Current SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: |
| Parquet | 10.604979 | 10.484002 | 11.000273 | 10.884283 |
| Direct Vortex | 18.808321 | 19.044943 | 19.313597 | 19.552272 |
| ORC | 15.052924 | 14.831529 | 15.434999 | 15.214012 |
| Arrow IPC | 9.966457 | 9.874745 | 10.353384 | 10.263851 |

Each input used one execution per request on the same build, with the
frozen source manifests, original memory and worker limits and five-second
deadline. The 111 include 110 ordinary matches and an independent check of
all 13 buckets for `monthly_like`. The comparison with saved local Polars,
DuckDB and DataFusion results uses 109 common answers. The supplied Linux
results stay separate. Session setup is outside the decision clock.

## Work assigned after pruning

The [shared reader admission](../../../../shardloom-vortex/src/local_primitive_relational_batch_parallel.rs)
checks how many independent ranges survive and how much memory is
available for readers and recorded batches. It can schedule the complete
first read of a repeated local source. PulseWeave workers read ranges.
One ordered consumer still validates, records and delivers the batches.
Each later scan applies its own predicates, offsets and limits.
Selective pushdown, prefill, spill, caller streams and insufficient
headroom keep their previous behavior.

On separate Parquet fixtures the physical ranges changed as follows.
The row counts include all sources in a query.

| Request | Prior tasks | Current tasks | Prior declined sources | Current declined sources | Decoded rows on both |
| --- | ---: | ---: | ---: | ---: | ---: |
| Q18 | 4 | 12 | 2 | 1 | 6,101,108 |
| Q21 | 5 | 13 | 3 | 2 | 5,482,343 |
| Q02 | 0 | 3 | 5 | 4 | 838,330 |

Q05, Q07 and Q13 kept their previous task counts. Q18 still detached
4,881,156 rows to build joins even though replay captured the original
4,881,060 rows without copying them. The task counts include multiple assignments
per worker.

| Engine ms, prior → trial | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: |
| Q18 | 453.306 → 447.086 | 2182.796 → 2240.450 | 541.725 → 508.593 | 429.202 → 420.738 |
| Q21 | 478.737 → 461.085 | 532.784 → 538.076 | 509.916 → 458.024 | 450.817 → 455.715 |
| Q02 | 587.292 → 542.538 | 752.815 → 761.846 | 601.620 → 546.310 | 546.842 → 514.411 |
| Q13 | 364.345 → 359.455 | 511.966 → 521.470 | 347.878 → 351.810 | 311.629 → 319.885 |
| Q05 | 318.867 → 322.246 | 1032.568 → 1043.050 | 405.827 → 407.483 | 263.700 → 264.810 |
| Q07 | 241.344 → 241.372 | 1177.445 → 1181.364 | 344.583 → 340.484 | 191.221 → 196.371 |

## Verification

All 547 focused tests passed. They covered ordered Parquet, ORC and
IPC delivery, partial and complete column reuse, throttling, cancellation,
changed sources and a memory denial. A nested attempt previously left
an unopened producer marked as started. The regression test rejects it
before admission, then reads and replays all 24,581 rows. Coverage
updates serialize only directory access. Reclamation remains nonblocking.

The 3,438 selected workspace tests, 54 public checks, 76 harness tests,
formatting, Clippy, result casts and report replay passed. CSV, TSV and
Avro remain paused.
