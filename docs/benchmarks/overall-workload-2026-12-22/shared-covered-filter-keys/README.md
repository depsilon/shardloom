# Reuse validated filter keys and exact scan projections

[Timing breakdown](timings.md) · [All 111 requests](cases.csv) ·
[Build and input identities](environment.json) ·
[Replay instructions](../../../../benchmarks/traditional_analytics/query_surface/overall_workload/README.md)

**Drop this trial.** All 444 answers matched. The 111 Parquet
workflows took 12.027 ms longer. Keep the
[short-page build](../shared-short-page-cutoffs/README.md) as the
reference. A single observation cannot establish a lasting slowdown.

| Input | Prior engine, s | Trial engine, s | Prior SQL through Arrow, s | Trial SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: |
| Parquet | 4.507986 | 4.510159 | 4.902397 | 4.914424 |
| Direct Vortex | 7.838324 | 7.822946 | 8.358767 | 8.349385 |
| ORC | 6.394191 | 6.433337 | 6.784705 | 6.827210 |
| Arrow IPC | 3.952632 | 3.955277 | 4.347306 | 4.344695 |

Revision `8fc2e5fd62a33f228fd799de71ad89643db77f7a` compared with
[Short page cutoffs](../shared-short-page-cutoffs/README.md). Each input ran once per statement.
The 111 include the independently verified truncating cast for
`monthly_like`. The four-engine comparison uses 109 common answers
and reuses the local Polars, DuckDB and DataFusion results. Session
setup and input preparation are outside the decision clock.

## What the controls show

The trial bound compatible lower and upper comparisons together
through the native Vortex provider. It moved a complete unchanged
record into its recipient and reserved independent schema credit on
delivery. Reordered fields, duplicate names, owner-bearing records and
partial rows still required explicit projection.

For a source with complete, previously admitted key columns, the
reader could reuse those keys before reading the selected payload.
The same predicate, membership and position checks applied in both
cases. The proof required a matching file generation and group, every
required key and enough optional memory. Only the existing single-file
Parquet owner could supply that proof. A sparse result could never
publish a complete field.

| Query subset across four inputs | Calls | Prior engine, ms | Trial engine, ms |
| --- | ---: | ---: | ---: |
| Point and hot lookups | 20 | 685.943 | 690.078 |
| Wide ranges | 16 | 414.776 | 392.171 |
| Numeric filters | 36 | 511.428 | 506.151 |
| Text search | 4 | 124.890 | 126.873 |
| All lookups | 36 | 1,100.719 | 1,082.249 |
| All filters | 40 | 636.318 | 633.024 |
| Joins | 96 | 4,950.126 | 4,929.472 |
| All queries | 444 | 22,693.133 | 22,721.720 |

The subset rows overlap their family totals. The four inputs saved
18.470 ms on lookups, 3.294 ms on filters and 20.654 ms on joins.
The complete engine sum rose by 28.586 ms. Other operators outweigh
the local changes in this pass.

### Separate correctness controls

On a fixture with two groups, reading the complete key first changed
the next filter from 8,192 decoded keys to zero and from two physical
groups to one. The same two original positions survived. Reading the
full payload afterward still decoded 8,192 rows. The nullable two-key
fixture checked partial coverage, separate key owners, a filter-only
key and positions spanning multiple batches. Pressure declined reuse.
Replacing the file released the old generation. The broad-filter
control counted evaluated rows even when the decoder read no keys.

Separately, 160 public results per build covered ten selections, four
inputs, one and four workers and two calls in a session with result
reuse disabled. In the four-worker range case, the source reported
1,029 decoded rows for Parquet, 2,048 for ORC and 133,201 for IPC on
both calls. Direct Vortex reported 1,029 delivered rows, a different
counter. The available source demand counters for rows decoded,
bytes, requests and groups showed no change between builds. The
preloaded fixture does not demonstrate a saving on those public calls.

The selected native tests passed 1,830 checks with six ignored. The
workspace, 65 selected CLI tests, installed-package controls and replay
checks passed. No CPU measurements or rival runs were added.
