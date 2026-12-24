# Reuse sealed sparse key filters through earlier joins

[Full timing tables](timings.md) · [Case clocks](cases.csv) ·
[Build and source identities](environment.json) ·
[Replay instructions](../../../../benchmarks/traditional_analytics/query_surface/overall_workload/README.md)

**Retain `e69ecf53a`.** The 111 Parquet workflows fell by 413.779 ms
(3.42%) against [decimal predicates](../decimal-predicates/README.md).
For the 109 common answers the same total fell from 11.450130 to
11.015618 s. Direct Vortex rose by 304.387 ms across the 111.

| Input | Prior engine, s | Current engine, s | Prior SQL through Arrow, s | Current SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: |
| Parquet | 11.712064 | 11.298729 | 12.109383 | 11.695604 |
| Direct Vortex | 18.963508 | 19.264376 | 19.469998 | 19.774385 |
| ORC | 16.280955 | 15.787342 | 16.660215 | 16.167760 |
| Arrow IPC | 11.135920 | 10.589805 | 11.510282 | 10.971120 |

Each input used one execution per request on the same build, with the
frozen source manifests, original memory and worker limits and five-second
deadline. The 111 include 110 ordinary matches and an independent check of
all 13 buckets for `monthly_like`. The comparison with saved local Polars,
DuckDB and DataFusion results uses 109 common answers. The supplied Linux
results stay separate. Session setup is outside the decision clock.

## Work removed

When a later join supplies an exact ordered index, an earlier inner
join can reuse its membership test on a build column. The existing
bounds path still handles narrow predicates. The new case considers
ordered distinct keys occupying at most one quarter of their span.
This is a cost hint. Only exact membership can remove a row for this
new case, and the final join checks the matches and emits all duplicates.

The filter follows the bound column through an earlier join only when
each skipped field is safe. Private batch intake and earlier checked
gathers can establish text and decimal validity. A retained file needs
its own proof for decimal payloads. An unrestricted Date32 can pass
on its physical domain. The same rule keeps restricted temporal values,
unproved text and non-finite values behind their validation boundaries.

On a separate fixture, Q07 delivered 4,996,777 rows across the scans,
down from 6,119,305. Build rows detached fell from 1,238,245 to 115,717.
The result matched and row groups read stayed at 27 of 28. Q02, Q05
and Q21 retained the same row and group counts. The reduction occurred
in the shared execution path after reading.

| Engine ms, prior → trial | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: |
| Q02 | 589.854 → 597.803 | 755.038 → 766.037 | 594.570 → 609.081 | 548.391 → 532.977 |
| Q05 | 318.276 → 324.281 | 1036.367 → 1062.480 | 415.359 → 413.459 | 263.016 → 262.080 |
| Q07 | 776.944 → 240.186 | 1115.111 → 1172.124 | 892.035 → 342.602 | 741.144 → 191.146 |
| Q10 | 236.971 → 236.906 | 401.849 → 399.786 | 344.217 → 348.870 | 184.946 → 185.742 |
| Q18 | 470.328 → 474.555 | 2161.775 → 2204.243 | 558.060 → 552.188 | 455.528 → 449.198 |
| Q21 | 703.518 → 721.889 | 567.582 → 569.957 | 739.722 → 776.079 | 701.122 → 695.541 |

Q07 saved 536.792 ms on Parquet from SQL through Arrow, more than the
overall gain. The other 110 workflows together rose by 123.013 ms.
Direct Vortex did not show the Q07 gain. The table preserves each
observation without attributing the other changes to the new filter.

## Checks

All 444 answers verified. The 236 focused native checks covered both
key orders, exact result rows, duplicate matches, detached build sizes,
reservation release, restricted temporal fields, non-finite payloads
and outer join behavior. The 3,438 selected workspace tests, 69 replay
harness checks and 54 public surface checks passed. Formatting, Clippy,
the public reference and byte-for-byte report replay passed. CSV,
TSV and Avro remain paused.
