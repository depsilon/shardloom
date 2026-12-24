# Retain winning keys and defer wide integer payloads

[Full timing tables](timings.md) · [Case clocks](cases.csv) ·
[Build and source identities](environment.json) ·
[Replay instructions](../../../../benchmarks/traditional_analytics/query_surface/overall_workload/README.md)

**Retain `ed88c3a6c`.** The 111 Parquet calls improved by 493.104 ms
(3.74%) against the [shared join filters](../join-domains/README.md).
Including session setup they fell from 13.344612 to 12.851452 s.
The 109 common Parquet calls fell from 12.506235 to 11.999765 s.

| Input | Prior engine, s | Current engine, s | Prior SQL through Arrow, s | Current SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: |
| Parquet | 12.774813 | 12.280921 | 13.171430 | 12.678326 |
| Direct Vortex | 19.359215 | 19.552553 | 19.867111 | 20.058487 |
| ORC | 16.763039 | 16.681462 | 17.147800 | 17.062696 |
| Arrow IPC | 11.536278 | 11.510204 | 11.917060 | 11.889923 |

Each input used one execution per request on the same build, with the
frozen source manifests, original memory and worker limits and five-second
deadline. The 111 include 110 ordinary matches and an independent check of
all 13 buckets for `monthly_like`. The comparison with saved local Polars,
DuckDB and DataFusion results uses 109 common answers. The supplied Linux
results stay separate. Session setup is outside the decision clock.

## What changed

The shared bounded sort carries the winning keys back to source order.
The same source owner can request just the other columns at the winning
positions and restore the requested order, including ties and offsets.
The admission requires direct integer fields and a physical reader with
exact row selection. Parquet supplies that capability in this trial.
A full payload group can still come from earlier coverage. Sparse reads
cannot publish a complete field. See the [source contract](../../../architecture/source-aware-execution-review-2026-12-13.md).

| Engine ms, prior → trial | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: |
| TOP_1 | 49.577 → 49.746 | 63.919 → 64.258 | 48.002 → 47.514 | 28.856 → 28.696 |
| TOP_4 | 88.827 → 57.377 | 107.182 → 106.583 | 109.922 → 109.901 | 56.331 → 56.208 |
| TOP_16 | 239.948 → 75.082 | 276.709 → 273.740 | 374.545 → 373.726 | 165.928 → 164.615 |
| TOP_32 | 450.620 → 100.203 | 493.820 → 490.253 | 757.933 → 739.465 | 311.431 → 308.297 |
| TOP-K | 1108.249 → 560.225 | 1393.364 → 1387.281 | 1815.340 → 1796.725 | 795.312 → 789.776 |

Across the nine Parquet Top-K cases, engine time fell 49.45%. The
four-, sixteen- and thirty-two-measure cases account for the reduction.
The one-measure case kept the ordinary scan. Direct Vortex rose by
191.376 ms overall. The other readers retain their own admitted
capabilities. A single pass cannot attribute changes on unaffected cases.

## Checks

A four-group test with adjacent and scattered winners read each
compressed column chunk once and delivered 16 payload rows for 2,048
ranked rows. The test checked repeated aliases, ties, nulls, offsets,
key reuse, a later full read, complete coverage and owner release.
The installed package checked the winning rows on five entry points
and four inputs, including the 40-row Parquet payload for 37 results
after an offset of three.

The build passed 139 native checks, 52 installed-package tests, 57
harness tests, 3,439 workspace tests and four preflights. Formatting,
Clippy and byte-for-byte report replay passed. CSV, TSV and Avro remain
paused. Competitor clocks were reused.
