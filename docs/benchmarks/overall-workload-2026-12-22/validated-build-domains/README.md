# Check build values before applying an inferred join predicate

[Full timing tables](timings.md) · [Case clocks](cases.csv) ·
[Build and source identities](environment.json) ·
[Replay instructions](../../../../benchmarks/traditional_analytics/query_surface/overall_workload/README.md)

**Drop `cce41e2e0`.** The 111 Parquet workflows took 160.188 ms
more than the [sparse key filter build](../sparse-join-filters/README.md).
Direct Vortex saved 181.832 ms. Keep the earlier build as the reference.

| Input | Prior engine, s | Current engine, s | Prior SQL through Arrow, s | Current SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: |
| Parquet | 11.298729 | 11.449511 | 11.695604 | 11.855792 |
| Direct Vortex | 19.264376 | 19.082285 | 19.774385 | 19.592553 |
| ORC | 15.787342 | 15.777544 | 16.167760 | 16.158276 |
| Arrow IPC | 10.589805 | 10.640433 | 10.971120 | 11.022413 |

Each input used one execution per request on the same build, with the
frozen source manifests, original memory and worker limits and five-second
deadline. The 111 include 110 ordinary matches and an independent check of
all 13 buckets for `monthly_like`. The comparison with saved local Polars,
DuckDB and DataFusion results uses 109 common answers. The supplied Linux
results stay separate. Session setup is outside the decision clock.

## Work removed

An inner join can derive a necessary predicate on a small build from
a disjunction over both inputs. The ordinary scan can already use it
when all input validation is established. The trial delayed that decision
until the shared join had the actual held text. It kept the original
predicate on the pairs, retained the original validation path on a
failed proof and bounded the check to one output batch of source rows.

On the separate six-table fixture the direct Vortex index went from
1,352,850 to 115,740 keys in Q07. The count of ordered range rows went
from 1,220,000 to 107,413. Parquet held at 115,717 keys and 107,413
ordered range rows. The Vortex scan still delivered 6,119,351 rows.
The four other Vortex controls kept their original counters.

| Engine ms, prior → trial | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: |
| Q02 | 597.803 → 635.692 | 766.037 → 758.392 | 609.081 → 606.478 | 532.977 → 548.970 |
| Q05 | 324.281 → 321.392 | 1062.480 → 1043.908 | 413.459 → 403.587 | 262.080 → 263.271 |
| Q07 | 240.186 → 241.026 | 1172.124 → 983.628 | 342.602 → 342.382 | 191.146 → 191.054 |
| Q10 | 236.906 → 240.062 | 399.786 → 406.771 | 348.870 → 345.312 | 185.742 → 184.468 |
| Q18 | 474.555 → 494.566 | 2204.243 → 2209.378 | 552.188 → 562.409 | 449.198 → 452.273 |
| Q21 | 721.889 → 722.042 | 569.957 → 574.829 | 776.079 → 764.845 | 695.541 → 698.269 |

The Q07 engine saving on direct Vortex was 188.496 ms. Q01 and Q02
on Parquet together rose by 136.201 ms from SQL through Arrow. One
observation does not establish the cause. Investigate the work before
the join index, especially payload reads and scan demand on held files.

## Checks

All 444 answers verified. The 238 focused tests checked eligible
and ineligible joins, memory release, ordering and hidden-field errors.
The 3,438 selected workspace tests, 54 public surface tests, 70 replay
harness checks, formatting, Clippy and report replay passed. CSV, TSV
and Avro remain paused. A concurrent compile tripped the release build
guard before execution. The replacement build and scored pass ran in
isolation. The candidate was reverted after the decision.
