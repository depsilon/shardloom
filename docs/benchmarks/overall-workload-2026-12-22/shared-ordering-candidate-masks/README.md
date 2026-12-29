# Filter bounded ordering candidates with exact integer words

[Timing breakdown](timings.md) · [All 111 requests](cases.csv) ·
[Build and input identities](environment.json) ·
[Replay instructions](../../../../benchmarks/traditional_analytics/query_surface/overall_workload/README.md)

**Drop `2f959ae7a`.** All 444 answers passed. The 36 ordering calls
saved 46.120 ms of engine work across the four inputs. The complete
Parquet workflow rose by 15.593 ms. Keep the completed-total ranking
build as the reference.

| Input | Prior engine, s | Trial engine, s | Prior SQL through Arrow, s | Trial SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: |
| Parquet | 4.670771 | 4.675467 | 5.071260 | 5.086854 |
| Direct Vortex | 7.984159 | 8.031924 | 8.510164 | 8.562702 |
| ORC | 6.550408 | 6.574027 | 6.943394 | 6.964914 |
| Arrow IPC | 4.088726 | 4.134083 | 4.477233 | 4.524320 |

Revision `2f959ae7ad78837a20bd88d2c37d38b29dd32143` compared with
[Completed totals](../shared-completed-total-ranking/README.md). Each input ran once per statement.
The 111 include the independently verified truncating cast for
`monthly_like`. The four-engine comparison uses 109 common answers
and reuses the local Polars, DuckDB and DataFusion results. Session
setup and input preparation are outside the decision clock.

## What the controls show

Once the bounded heap filled, this trial compared the leading fixed-width
order value with the current boundary in words of up to 64 rows. Only
candidates that could still win reached the full comparator. A tie on the
leading key remained eligible when a second key could decide the result.
The existing order owner still handled nulls, direction, source order,
offsets and retained payloads. Floating-point values stayed on their
original comparison path.

An ascending 8,192-row control with a limit of two needed only one full
comparison. The controls also exercised late winners, duplicate keys
spanning input batches, and integers beyond the exact range of a double.
A separate 196,659-row fixture used nullable signed extremes, three keys,
137 retained positions and an offset of 17. All 32 full and filtered
checks matched independent answers at one and four workers across
Parquet, direct Vortex, ORC and IPC.

| Query subset across four inputs | Calls | Prior engine, ms | Trial engine, ms |
| --- | ---: | ---: | ---: |
| Filtered rankings | 16 | 781.295 | 775.445 |
| Single payload | 4 | 126.599 | 114.103 |
| Four payloads | 4 | 153.190 | 141.867 |
| Sixteen payloads | 4 | 289.466 | 283.567 |
| Thirty-two payloads | 4 | 478.090 | 470.714 |
| All ordering with limits | 36 | 1,994.416 | 1,948.296 |
| All grouped reports | 100 | 3,577.662 | 3,614.663 |
| All TPC-H queries | 88 | 9,691.416 | 9,739.515 |

The rows overlap. The improvement on ordering did not extend to the
whole workload. The trial changed no CPU policy, and no scaling run
was used to overrule the complete workflow.
