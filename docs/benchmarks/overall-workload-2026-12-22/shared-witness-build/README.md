# Read one build source for two ordered existence checks

[Full timing tables](timings.md) · [Case clocks](cases.csv) ·
[Build and source identities](environment.json) ·
[Replay instructions](../../../../benchmarks/traditional_analytics/query_surface/overall_workload/README.md)

**Drop `d756e23df`.** The 111 Parquet workflows rose by 45.768 ms
(0.38%) against [decimal predicates](../decimal-predicates/README.md).
Keep `61587423d` as the reference. The 109 common calls rose from
11.450130 to 11.476637 s.

| Input | Prior engine, s | Trial engine, s | Prior SQL through Arrow, s | Trial SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: |
| Parquet | 11.712064 | 11.757541 | 12.109383 | 12.155151 |
| Direct Vortex | 18.963508 | 19.169428 | 19.469998 | 19.679508 |
| ORC | 16.280955 | 16.342264 | 16.660215 | 16.727333 |
| Arrow IPC | 11.135920 | 11.071732 | 11.510282 | 11.453056 |

Each input used one execution per request on the same build, with the
frozen source manifests, original memory and worker limits and five-second
deadline. The 111 include 110 ordinary matches and an independent check of
all 13 buckets for `monthly_like`. The comparison with saved local Polars,
DuckDB and DataFusion results uses 109 common answers. The supplied Linux
results stay separate. Session setup is outside the decision clock.

## Work removed

The shared execution layer recognized a left semi join feeding a left
anti join when both comparisons used ordered witnesses over the same
owned input. One scan lent each batch to both original build pipelines.
Each kept its own filter, key extrema, probe result and null semantics.
The trial excluded independent sources, external batches, ordered
limits, computed projections and potentially fallible predicates.

For Q21 on a separate fixture of 4,881,060 line items, the build pair
used one scan. The independent probe still needed its scan. Total rows
delivered across all sources fell from 15,244,439 to 10,363,379.
All 100 output rows matched. Peak native reservations stayed at
633,209,383 bytes. Two full witness tables were still built.

| Engine ms, prior → trial | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: |
| Q04 | 131.499 → 131.765 | 137.396 → 138.960 | 128.013 → 127.737 | 117.052 → 117.518 |
| Q18 | 470.328 → 483.188 | 2161.775 → 2214.881 | 558.060 → 569.281 | 455.528 → 453.323 |
| Q21 | 703.518 → 660.508 | 567.582 → 561.482 | 739.722 → 693.888 | 701.122 → 632.704 |
| Q22 | 328.360 → 330.371 | 238.118 → 234.349 | 325.758 → 330.087 | 313.293 → 314.995 |

Q21 improved across the four inputs. On Parquet it saved 43.011 ms from
SQL through Arrow. In the same pass the remaining workflows together
cost 88.779 ms more. The trial supplies one observation per call and
does not establish the cause of changes on other queries.

## Checks

All 444 answers verified. The native selection passed 186 tests and
the workspace selection passed 3,438. Independent checks covered 16
small and 12 larger queries, 68 replay harness tests and 54 public
surface tests. The direct file test verified one scan per source,
cancellation, repeat execution and reservation release. Batch tests
exercised missing keys, nulls, distinct inputs and ordered limits.
Formatting, Clippy, the public reference and byte-for-byte report
replay passed. CSV, TSV and Avro remain paused. Revert `60cd4716f`
restored the exact parent tree.
