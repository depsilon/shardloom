# Share integer membership across exact counts and set operations

[Timing breakdown](timings.md) · [All 111 requests](cases.csv) ·
[Build and input identities](environment.json) ·
[Replay instructions](../../../../benchmarks/traditional_analytics/query_surface/overall_workload/README.md)

**Retain `b70f8ff98` by explicit maintainer decision.** The
original rule returned drop. The Parquet total rose 102.688 ms to
6.272398709 s. Across all inputs the 20 DISTINCT calls fell from
475.83 to 347.13 ms. Keep the separate Vortex regression visible.
The comparison parent for subsequent work is this exact build.

| Input | Prior engine, s | Trial engine, s | Prior SQL through Arrow, s | Trial SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: |
| Parquet | 5.772081 | 5.854211 | 6.169711 | 6.272399 |
| Direct Vortex | 10.393887 | 10.653668 | 10.907875 | 11.185314 |
| ORC | 8.194198 | 8.191542 | 8.578122 | 8.587958 |
| Arrow IPC | 5.429957 | 5.394036 | 5.814918 | 5.776912 |

Revision `b70f8ff985a9bb3026454c78d5bc0386a200043a` compared with
[shared source grants](../shared-source-grants/README.md). Each input ran once per statement.
The 111 include the independently verified truncating cast for
`monthly_like`. The four-engine comparison uses 109 common answers
and reuses the local Polars, DuckDB and DataFusion results. Session
setup and input preparation are outside the decision clock.

## What the controls show

Each worker groups integer values into sets of up to 64 bits.
The receiver maps each local group to the final ordinal and counts
only new bits. Filtered binary sets and grouped counts share storage,
growth checks and cancellation. A bounded scalar domain can use up
to one word per input row within the existing memory limits. Eligible
raw Vortex counts use the same aggregate as the other readers.
Computed columns and explicit spill grants keep their own admission
requirements.

All 444 answers passed. The grouped integer case went from 26.32 to
12.17 ms of engine time on Parquet, 30.03 to 13.92 ms on ORC and
26.45 to 8.34 ms on IPC. On direct Vortex it went from 36.30 to
48.11 ms. The clustered scalar on that input went from 14.03 to
31.01 ms. Check read, validation and value ownership before assigning
that difference to any one operation.

The [CPU study](../worker-scaling-membership/README.md#cpu-use-by-family-and-input)
verified 1,332 answers. Average CPU use was 84.6% at four and
64.3% on automatic. DISTINCT alone averaged 93.7% and 67.9%.
Keep the study out of the workflow decision.
