# Combine consecutive signed witnesses before updating a join

[Full timing tables](timings.md) · [Case clocks](cases.csv) ·
[Build and source identities](environment.json) ·
[Replay instructions](../../../../benchmarks/traditional_analytics/query_surface/overall_workload/README.md)

**Drop `6a43c3714`.** The 111 Parquet workflows rose by 11.831 ms
(0.10%) against [decimal predicates](../decimal-predicates/README.md).
Keep `61587423d` as the measured parent. The 109 common calls fell by
1.575 ms. Only the full set determines the decision.

| Input | Prior engine, s | Trial engine, s | Prior SQL through Arrow, s | Trial SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: |
| Parquet | 11.712064 | 11.726116 | 12.109383 | 12.121214 |
| Direct Vortex | 18.963508 | 19.122647 | 19.469998 | 19.632860 |
| ORC | 16.280955 | 16.337098 | 16.660215 | 16.717149 |
| Arrow IPC | 11.135920 | 11.113437 | 11.510282 | 11.494874 |

Each input used one execution per request on the same build, with the
frozen source manifests, original memory and worker limits and five-second
deadline. The 111 include 110 ordinary matches and an independent check of
all 13 buckets for `monthly_like`. The comparison with saved local Polars,
DuckDB and DataFusion results uses 109 common answers. The supplied Linux
results stay separate. Session setup is outside the decision clock.

## Where it helped

| Engine ms, prior → trial | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: |
| Q04 | 131.499 → 126.830 | 137.396 → 133.613 | 128.013 → 121.181 | 117.052 → 110.977 |
| Q18 | 470.328 → 477.824 | 2161.775 → 2197.311 | 558.060 → 547.394 | 455.528 → 444.362 |
| Q21 | 703.518 → 688.930 | 567.582 → 552.812 | 739.722 → 719.892 | 701.122 → 661.769 |
| Q22 | 328.360 → 327.625 | 238.118 → 236.686 | 325.758 → 324.770 | 313.293 → 315.831 |

Q04 and Q21 use the shared existence join. Q18 is a nearby control.
Q21 still reads overlapping key columns on separate passes. Compressing
the values after each read cannot eliminate that source work. A future
attempt should establish equivalent source identity, projections, filters,
and error order before sharing a read. Preserve the independent ownership
and completion checks of every consumer.

The trial read non-null signed 64-bit keys from their checked page
owners. It folded consecutive equal keys and their minimum and maximum
witnesses before updating the existing sequence or hash index. Nulls,
other widths and changed physical types kept their exact conversions.
One two-page test needed five index updates for 2,058 rows. It checked
both join kinds, inversions, boundary values, null probes, a key split
across pages and a run longer than the cancellation interval.

## Checks

All 444 answers verified. The native selection passed 161 tests, and
the workspace selection passed 3,438. The 16 small and 12 larger questions
on independent fixtures passed, including Q08. The replay harness passed
67 tests and the installed public suite passed 54. Formatting, Clippy,
the public reference and byte-for-byte report replay passed. CSV, TSV
and Avro remain paused. Revert `77af609e6` restored the exact parent tree.
