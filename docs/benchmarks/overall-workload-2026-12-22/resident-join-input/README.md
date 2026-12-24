# Hold validated replay input through shared join builds

[Full timing tables](timings.md) · [Case clocks](cases.csv) ·
[Build and source identities](environment.json) ·
[Replay instructions](../../../../benchmarks/traditional_analytics/query_surface/overall_workload/README.md)

**Retain `8bd6ccb51`.** All 444 answers verified. The 111 Parquet workflows
used 3.935 ms less than the [ordered replay build](../ordered-replay-workers/README.md).
Parquet engine time fell by 7.494 ms. Direct Vortex SQL through Arrow
fell by 222.681 ms, ORC rose by 134.691 ms and IPC rose by 212.288 ms.
These are single observations. The new borrowing rule concerns resident
decoder batches. It cannot explain changes in the direct Vortex scan.

| Input | Prior engine, s | Current engine, s | Prior SQL through Arrow, s | Current SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: |
| Parquet | 10.484002 | 10.476508 | 10.884283 | 10.880347 |
| Direct Vortex | 19.044943 | 18.821290 | 19.552272 | 19.329592 |
| ORC | 14.831529 | 14.955882 | 15.214012 | 15.348703 |
| Arrow IPC | 9.874745 | 10.080733 | 10.263851 | 10.476139 |

Each input used one execution per request on the same build, with the
frozen source manifests, original memory and worker limits and five-second
deadline. The 111 include 110 ordinary matches and an independent check of
all 13 buckets for `monthly_like`. The comparison with saved local Polars,
DuckDB and DataFusion results uses 109 common answers. The supplied Linux
results stay separate. Session setup is outside the decision clock.

## Where a retained join can avoid a copy

The shared build operator knows the exact source and its validated types.
It checks whether the source is currently lending a record it already
retains for replay. During that handoff the join can hold a projected
record with its own schema reservation. The source keeps the original
buffers charged. The handoff ends on return or error, including nested
delivery. A source that merely expects a later replay is insufficient.
Transient tails on the first read, unverified values, spill and external
producers keep the usual ownership and validation rules.

The separate Parquet fixtures count rows copied into retained join
batches across all inputs in a query. These counts exclude the work of
putting a record into replay in the first place.

| Query | Prior rows copied | Current rows copied | Prior batches copied | Current batches copied |
| --- | ---: | ---: | ---: | ---: |
| Q18 | 4,881,156 | 96 | 2,470 | 86 |
| Q02 | 1,426,775 | 762,770 | 1,028 | 378 |
| Q21 | 3,686,308 | 3,686,308 | 2,681 | 2,681 |

Q05, Q07 and Q13 also kept their prior counts. A join over a derived
relation cannot assume the input record is owned by replay. Execution
times below come from the separate scored files.

| Engine ms, prior → trial | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: |
| Q18 | 447.086 → 417.883 | 2240.450 → 2190.921 | 508.593 → 512.939 | 420.738 → 419.663 |
| Q21 | 461.085 → 456.404 | 538.076 → 536.751 | 458.024 → 457.992 | 455.715 → 493.752 |
| Q02 | 542.538 → 516.866 | 761.846 → 766.697 | 546.310 → 531.488 | 514.411 → 507.417 |
| Q13 | 359.455 → 363.297 | 521.470 → 474.731 | 351.810 → 352.167 | 319.885 → 326.570 |
| Q05 | 322.246 → 319.298 | 1043.050 → 1020.797 | 407.483 → 406.457 | 264.810 → 270.051 |
| Q07 | 241.372 → 240.627 | 1181.364 → 1191.936 | 340.484 → 335.817 | 196.371 → 193.966 |

## Checks

A 16,389-row regression test first observed all rows being detached.
The first consumer now copies only the five-row tail and a later
consumer of the same resident records copies none. One and four workers
preserve the projected values, decimal signs, NULLs, order, repeated
results and final memory balance. A separate 32,768-row self join
requires zero detached rows at both handoffs.

The 3,438 selected workspace tests, 54 public checks, 77 harness tests,
formatting, Clippy, independent casts and report replay passed. CSV,
TSV and Avro remain paused.
