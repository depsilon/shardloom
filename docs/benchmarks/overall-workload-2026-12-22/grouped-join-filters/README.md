# Share grouped membership with an earlier join build

[Full timing tables](timings.md) · [Case clocks](cases.csv) ·
[Build and source identities](environment.json) ·
[Replay instructions](../../../../benchmarks/traditional_analytics/query_surface/overall_workload/README.md)

**Drop `3e5f3173e`.** The 111 Parquet workflows took 17.674 ms more
than the [sparse filter build](../sparse-join-filters/README.md).
Q18 used more engine time on each input. The smaller index alone did
not justify keeping the change.

| Input | Prior engine, s | Current engine, s | Prior SQL through Arrow, s | Current SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: |
| Parquet | 11.298729 | 11.309822 | 11.695604 | 11.713278 |
| Direct Vortex | 19.264376 | 19.355543 | 19.774385 | 19.868296 |
| ORC | 15.787342 | 15.820225 | 16.167760 | 16.205901 |
| Arrow IPC | 10.589805 | 10.755205 | 10.971120 | 11.147908 |

Each input used one execution per request on the same build, with the
frozen source manifests, original memory and worker limits and five-second
deadline. The 111 include 110 ordinary matches and an independent check of
all 13 buckets for `monthly_like`. The comparison with saved local Polars,
DuckDB and DataFusion results uses 109 common answers. The supplied Linux
results stay separate. Session setup is outside the decision clock.

## What changed

A grouped semi-join can prove that an inner join needs only a subset of
a repeated build. The trial followed the bound column through one inner
join alias or directly to the membership owner. It completed the original
grouped build, lent a selective filter to the other scan and returned
the same sealed index to the original join. One execution owned the
build and its memory credit. The original equality, multiplicity, null
handling and downstream validation still applied. External producers,
residuals and unsupported domains were excluded.

## Separate work checks

Both Q18 fixtures returned the same 48 rows. On Parquet, the number
of rows copied out of incoming batches for join builds fell from
4,881,156 to 21,054. Replay still visited 4,881,060 rows, and the reader
still needed all 26 row groups. On direct Vortex, delivered scan rows
fell from 11,106,620 to 6,225,896 and indexed keys fell from
1,303,045 to 83,093. These counts come from independent fixtures.
They do not establish the reason for the measured slowdown.

| Engine ms, prior → trial | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: |
| Q02 | 597.803 → 588.884 | 766.037 → 767.744 | 609.081 → 621.342 | 532.977 → 545.505 |
| Q05 | 324.281 → 318.971 | 1062.480 → 1030.648 | 413.459 → 413.625 | 262.080 → 265.685 |
| Q07 | 240.186 → 239.605 | 1172.124 → 1180.729 | 342.602 → 341.148 | 191.146 → 190.809 |
| Q10 | 236.906 → 236.910 | 399.786 → 406.785 | 348.870 → 346.578 | 185.742 → 183.348 |
| Q18 | 474.555 → 510.798 | 2204.243 → 2331.565 | 552.188 → 583.178 | 449.198 → 476.518 |
| Q21 | 721.889 → 733.737 | 569.957 → 572.648 | 776.079 → 779.854 | 695.541 → 706.161 |

The restricted build still requires the complete grouped scan. A future
trial should remove the repeated work itself and check the cost of
applying a small domain before rebuilding an index.

## Checks

All 444 answers verified. The 237 focused tests included duplicate and
null keys, empty domains, repeat execution, a different source, outer
joins and hidden validation. The 3,438 selected workspace tests, 54
public surface checks, 71 harness tests, formatting, Clippy and report
replay passed. CSV, TSV and Avro remain paused.
