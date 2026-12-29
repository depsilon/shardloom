# Apply projected join keys once when retaining each build batch

[Timing breakdown](timings.md) · [All 111 requests](cases.csv) ·
[Build and input identities](environment.json) ·
[Replay instructions](../../../../benchmarks/traditional_analytics/query_surface/overall_workload/README.md)

**Retain `fe04570e6`.** All 444 answers passed. Parquet saved
220.871 ms from SQL through Arrow. All four totals fell. Their sum
went from 29.126 to 28.346 s. The [CPU check](../worker-scaling-selected-build/README.md)
verified another 1,332 answers.

| Input | Prior engine, s | Trial engine, s | Prior SQL through Arrow, s | Trial SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: |
| Parquet | 5.596222 | 5.386224 | 6.019403 | 5.798531 |
| Direct Vortex | 8.778905 | 8.546819 | 9.347274 | 9.079512 |
| ORC | 7.756786 | 7.635832 | 8.171837 | 8.041251 |
| Arrow IPC | 5.158562 | 5.014653 | 5.587180 | 5.426885 |

Revision `fe04570e6b46c542c43cb1f2a04a8ebde71262e9` compared with
[shared decimal selection](../shared-decimal-selection/README.md). Each input ran once per statement.
The 111 include the independently verified truncating cast for
`monthly_like`. The four-engine comparison uses 109 common answers
and reuses the local Polars, DuckDB and DataFusion results. Session
setup and input preparation are outside the decision clock.

## What the controls show

When two inner joins share a filtered input, a field of the completed
first build can bound the keys of the next one. Resolve the field through
the join projection, verify every signed key within the proposed interval
and charge the bit set before publishing it. A wrong origin, an outlier,
a shared source or missing credit declines the restriction.

This differs from the [earlier trial](../shared-projected-keys/README.md)
at the point of use. Run the original input checks. Apply the restriction
once at build retention, while the reader or worker owns the array.
Compact sparse native records without validating an unobserved decimal.
Keep dense native batches and shared replay intact. Both joins still
perform exact matching and preserve duplicates.

On three independent Parquet controls the combined build key count
fell from 2,610,581 to 462,051. Detached build rows fell from 9,545,460
to 1,781,281. ORC and Arrow IPC produced the same counts. The direct
Vortex build key total fell from 2,617,232 to 468,708. Peak reserved
memory there rose from 125.1 to 129.9 MiB for Q05, even though its
index was smaller.

| Scored SQL through Arrow, all four inputs | Parent, ms | Selected build, ms |
| --- | ---: | ---: |
| Q03 | 452.32 | 607.78 |
| Q05 | 546.98 | 553.78 |
| Q10 | 614.65 | 535.01 |

Q03 slowed on every input. Q10 improved on all four. All ten complete
family totals fell, including families that did not use this restriction.
A single pass cannot isolate how much of the overall change came from
this mechanism. Keep the measured decision and check the extra CPU
spent on Q03 and Q05 before expanding the selection.

Tests cover signed bounds, nulls, repeated keys on both sides, aliases,
one and four workers, late invalid values, credited storage and replay.
The installed build passed 67 public checks and 84 independent
operator results across the four inputs.
