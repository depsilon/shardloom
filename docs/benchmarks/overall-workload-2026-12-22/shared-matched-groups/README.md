# Reuse integer group slots over selected join positions

[Timing breakdown](timings.md) · [All 111 requests](cases.csv) ·
[Build and input identities](environment.json) ·
[Replay instructions](../../../../benchmarks/traditional_analytics/query_surface/overall_workload/README.md)

**Drop `082989377`.** All 444 answers passed. The 111 Parquet
workflows took 26.793 ms longer. The four-input total rose from
27.804 s to 27.857 s. Keep the shared probe build as the reference.
No additional worker pass was run.

| Input | Prior engine, s | Trial engine, s | Prior SQL through Arrow, s | Trial SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: |
| Parquet | 5.294290 | 5.310779 | 5.694406 | 5.721199 |
| Direct Vortex | 8.288696 | 8.420678 | 8.809223 | 8.942865 |
| ORC | 7.540739 | 7.488253 | 7.929663 | 7.884422 |
| Arrow IPC | 4.977150 | 4.909426 | 5.370456 | 5.308405 |

Revision `082989377d805bd757264938e20eadc6acf3de2f` compared with
[Probe consumers](../shared-probe-consumers/README.md). Each input ran once per statement.
The 111 include the independently verified truncating cast for
`monthly_like`. The four-engine comparison uses 109 common answers
and reuses the local Polars, DuckDB and DataFusion results. Session
setup and input preparation are outside the decision clock.

## What the controls show

Grouped joins used the ordinary integer group directory on validated
match positions. The directory could cover compact domains from two
different sources. A new key outside the range forced a rebuild in
first-seen order. A missing outer row and an integer zero stayed distinct.

The separate 4,098-row test crossed two frames, including repeated,
segmented, selected and nullable keys near the signed and unsigned
limits. It used one directory with no exact hash lookups until a distant
key arrived. Reindexing preserved the 19 groups and released its credits.
The outer join controls checked the same distinction with one and four
workers.

| Two grouped star joins | Prior SQL through Arrow, ms | Trial SQL through Arrow, ms |
| --- | ---: | ---: |
| Parquet | 338.408 | 299.485 |
| Direct Vortex | 788.318 | 758.327 |
| ORC | 446.686 | 394.130 |
| Arrow IPC | 327.343 | 285.617 |

These two requests saved 163.196 ms across inputs. Standalone joins
as a whole saved 95.041 ms. The full Parquet result did not improve.
One pass cannot isolate the cause of movement in other requests.
Revisit the mechanism only with a different way to avoid the extra
key walk. The installed build passed 67 public checks, 84 independent
operator results and 48 controls each for numeric ordering, text
ordering and sets.
