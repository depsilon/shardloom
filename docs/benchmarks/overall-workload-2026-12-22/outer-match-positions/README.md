# Group directly from repeated outer join positions

[Full timing tables](timings.md) · [Case clocks](cases.csv) ·
[Build and source identities](environment.json) ·
[Replay instructions](../../../../benchmarks/traditional_analytics/query_surface/overall_workload/README.md)

**Retain `8692b4379`.** All 444 answers verified. The 111 Parquet
workflows used 147.057 ms less than the [sparse filter build](../sparse-join-filters/README.md).
Direct Vortex used 93.044 ms more. The four inputs use the same
executable and the same workload definition.

| Input | Prior engine, s | Current engine, s | Prior SQL through Arrow, s | Current SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: |
| Parquet | 11.298729 | 11.152020 | 11.695604 | 11.548547 |
| Direct Vortex | 19.264376 | 19.357425 | 19.774385 | 19.867429 |
| ORC | 15.787342 | 15.682913 | 16.167760 | 16.063279 |
| Arrow IPC | 10.589805 | 10.468477 | 10.971120 | 10.848362 |

Each input used one execution per request on the same build, with the
frozen source manifests, original memory and worker limits and five-second
deadline. The 111 include 110 ordinary matches and an independent check of
all 13 buckets for `monthly_like`. The comparison with saved local Polars,
DuckDB and DataFusion results uses 109 common answers. The supplied Linux
results stay separate. Session setup is outside the decision clock.

## What changed

The last join feeding a grouped reduction may produce more than one
match per key. The [position producer](../../../../shardloom-vortex/src/local_primitives/native_relational_join_matches.rs)
already emits each matching pair, records matched build rows and emits
the unmatched tail once. A sealed outer join can now feed those bounded
batches to the shared aggregate. Missing positions still produce NULL.
The separate uniqueness proof still gates one-to-one sizing and any
shortcut that omits the duplicate iterator. Earlier outer joins, residual
predicates and unsupported representations keep their ordinary execution.

## Work and scope

In a separate Parquet fixture, the outer join moved from declining all
61 probe batches to reducing 1,248,349 pairs in 651 batches. It checked
2,496,698 cells. The build still detached 1,206,846 rows. Direct Vortex
did not admit that reduction. Its held text predicate still needs a proof
before it can leave the join. The small Vortex Q13 difference cannot be
attributed to this reduction.

| Engine ms, prior → trial | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: |
| Q13 | 495.645 → 364.684 | 900.031 → 888.358 | 461.004 → 351.416 | 456.472 → 310.844 |
| Q02 | 597.803 → 583.784 | 766.037 → 761.558 | 609.081 → 608.314 | 532.977 → 540.748 |
| Q18 | 474.555 → 478.628 | 2204.243 → 2234.423 | 552.188 → 553.061 | 449.198 → 447.373 |
| Q21 | 721.889 → 716.359 | 569.957 → 575.253 | 776.079 → 754.711 | 695.541 → 693.613 |

Q13 accounted for 130.961 ms of the 146.709 ms reduction in Parquet
engine time. These are single observations. They support keeping the
change on the complete workload and do not establish a gain for every
outer join.

## Verification

The 245 focused checks exercised duplicates, unmatched tails, NULLs,
key bounds, skew, cancellation, memory pressure and repeated execution.
The 3,438 selected workspace tests, 54 public checks, 72 harness tests,
formatting, Clippy, cast verification and report replay passed. CSV, TSV
and Avro remain paused.
