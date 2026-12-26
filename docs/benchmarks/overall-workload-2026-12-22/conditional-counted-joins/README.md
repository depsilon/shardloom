# Use checked build predicates for grouped left counts

[Timing breakdown](timings.md) · [All 111 requests](cases.csv) ·
[Build and input identities](environment.json) ·
[Replay instructions](../../../../benchmarks/traditional_analytics/query_surface/overall_workload/README.md)

**Retain the change.** All 444 answers matched. The complete Parquet
workflow improved by 21.405 ms. The small difference is a single
observation. Q13 improved on every input.

| Input | Prior engine, s | Trial engine, s | Prior SQL through Arrow, s | Trial SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: |
| Parquet | 8.318309 | 8.292971 | 8.708758 | 8.687353 |
| Direct Vortex | 13.910539 | 13.615203 | 14.412661 | 14.120496 |
| ORC | 12.744874 | 12.569794 | 13.127455 | 12.949644 |
| Arrow IPC | 7.809311 | 7.752610 | 8.186509 | 8.130639 |

Revision `ce866d4c10f29cd289646ae3872959916f5ad036` compared with
[selective probe domains](../selective-probe-domains/README.md). Each input ran once per statement.
The 111 include the independently verified truncating cast for
`monthly_like`. The four-engine comparison uses 109 common answers
and reuses the local Polars, DuckDB and DataFusion results. Session
setup and input preparation are outside the decision clock.

## What the controls show

The [ordinary grouped join](../../../../shardloom-vortex/src/local_primitives/native_relational_join_counts.rs)
can evaluate a right-only condition over complete validated batches
before summarizing matching keys. If the value proof or an expression
over a dictionary domain fails, the original rows stay available to
the ordinary matched-position evaluator. Nullable counted payloads
still require their positions. The [shared text evaluator](../../../../shardloom-vortex/src/local_primitives/native_relational_scalar_batch.rs)
can find two non-overlapping literal spans in order when the compiled
pattern permits arbitrary text before, between and after them.

| Q13 engine, ms | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: |
| Parent | 151.090 | 474.227 | 143.793 | 142.728 |
| Trial | 113.531 | 169.435 | 105.890 | 106.317 |

On the independent Q13 data both Parquet and direct Vortex reduced
1,220,000 build rows to 1,206,846 accepted rows and 82,997 keys.
The Vortex count consumer used 61 batches instead of 620, matching
Parquet. Both reported 1,248,349 logical matches and 2,496,698 cell
checks. Separate controls cover repeated probes, empty groups, NULL
extensions, malformed text and invalid unused dictionary entries,
memory release, Unicode and overlapping patterns. Diagnostic counters
were absent from the timed build.
