# Reuse exact partition and peer boundaries in shared window execution

[Timing breakdown](timings.md) · [All 111 requests](cases.csv) ·
[Build and input identities](environment.json) ·
[Replay instructions](../../../../benchmarks/traditional_analytics/query_surface/overall_workload/README.md)

**Drop this trial.** All 444 answers matched. The window improved
on every input. The 111 Parquet workflows took 106.778 ms longer.
Keep the [short-page build](../shared-short-page-cutoffs/README.md).

| Input | Prior engine, s | Trial engine, s | Prior SQL through Arrow, s | Trial SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: |
| Parquet | 4.507986 | 4.603146 | 4.902397 | 5.009176 |
| Direct Vortex | 7.838324 | 7.919628 | 8.358767 | 8.451616 |
| ORC | 6.394191 | 6.456246 | 6.784705 | 6.848742 |
| Arrow IPC | 3.952632 | 4.006034 | 4.347306 | 4.405952 |

Revision `a8c93b28212bdd527a2492238f8679984136d61f` compared with
[Short page cutoffs](../shared-short-page-cutoffs/README.md). Each input ran once per statement.
The 111 include the independently verified truncating cast for
`monthly_like`. The four-engine comparison uses 109 common answers
and reuses the local Polars, DuckDB and DataFusion results. Session
setup and input preparation are outside the decision clock.

## What the controls show

The final ordering step marked the start of each known partition
in the resident row permutation. Only a complete merge of validated
integer pairs also marked peers. An original row position resolves
ties for sorting and does not split a peer group. Hash partitioning
proves only the partition boundaries, so those windows still compare
the order keys within each partition.

Two previously unused bits carried the markers without a second
row vector. Each consumer reads the original position. Unsupported
extents and unproved or spilled orders keep their existing comparison
path. Window evaluation, cancellation and result order are shared
across inputs.

| Query subset across four inputs | Calls | Prior engine, ms | Trial engine, ms |
| --- | ---: | ---: | ---: |
| Partitioned window | 4 | 81.961 | 78.157 |
| All Top-K | 36 | 2,012.099 | 2,017.235 |
| Grouped results | 100 | 3,548.391 | 3,617.330 |
| All queries | 444 | 22,693.133 | 22,985.054 |

The window saved 3.805 ms across four inputs, including 1.066 ms
on Parquet. The other 110 Parquet queries together took 96.226 ms
more inside the engine. A single observation cannot establish the
cause of movement outside windows.

Separate SQL checks used 33,113 rows, a skewed partition, missing
keys and ties. Five statements exercised ranking, offsets, rolling
sums, peer counts and ordered limits on four inputs at one and four
workers. Each statement ran twice with result reuse disabled.
Both builds returned all 80 expected results.

Native tests compared every row of an uneven 19,807-row integer
window between one and multiple workers. The merged order required
no further partition or peer comparisons. Other checks covered
slices of marked positions, cancellation, denied credit, spill
recovery and calendar frames whose lower bound moves backward.
