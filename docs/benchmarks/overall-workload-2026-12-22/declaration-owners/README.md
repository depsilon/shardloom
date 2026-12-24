# Share native declaration ownership across SQL and DataFrame actions

[Full timing tables](timings.md) · [Case clocks](cases.csv) ·
[Build and source identities](environment.json) ·
[Replay instructions](../../../../benchmarks/traditional_analytics/query_surface/overall_workload/README.md)

**Retain `e1b4c9624`.** All 444 answers verified. The full Parquet
workflow fell by 0.321347 s (2.22%) against the
[shared label build](../shared-label-positions/README.md). The native
library and CLI were byte-identical to that parent. The engine clock
accounts for 0.315182 s of the difference. This pass does not establish
that the Python edits made the engine faster.

| Input | Prior engine, s | Current engine, s | Prior SQL through Arrow, s | Current SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: |
| Parquet | 14.044489 | 13.729307 | 14.446875 | 14.125529 |
| Direct Vortex | 20.380014 | 19.666733 | 20.913983 | 20.179120 |
| ORC | 18.038175 | 17.570425 | 18.427607 | 17.952312 |
| Arrow IPC | 12.914304 | 12.642018 | 13.300541 | 13.023567 |

Each input used one execution per request on the same build, with the
frozen source manifests, original memory and worker limits and five-second
deadline. The 111 include 110 ordinary matches and an independent check of
all 13 buckets for `monthly_like`. The comparison with saved local Polars,
DuckDB and DataFusion results uses 109 common answers. The supplied Linux
results stay separate. Session setup is outside the decision clock.

## Shared work and release semantics

A scan, SQL statement or set with no further operations shares its source's
declaration and lock. A transformation gets a separate declaration. Changing
only the action's engine mode keeps the transformation intact. The graph and
mapping binders now register owners with the same rule. Releasing one client
cannot invalidate a declaration another client has rebound. Inspection
leaves no new cached plan and requires no data read.

For a statement whose parents already own all inputs, the adapters omit
empty file, table, range, batch and native source lists. Bound relations
and parameters still enter the Rust session. Repeated inputs with competing
owners still require conflict checks. There is no new execution path.

## First use and later declarations

Use the same split as the [first-use review](../first-use/README.md).
Take the first row of each profile and memory grant in file order, then the
remaining rows. Exclude the independently checked cast from this split
only. Each later row is a different SQL statement.

| SQL declaration, total ms | Prior first 6 | Current first 6 | Prior later 104 | Current later 104 |
| --- | ---: | ---: | ---: | ---: |
| Parquet | 27.375 | 27.038 | 15.903 | 15.677 |
| Direct Vortex | 28.084 | 26.992 | 17.532 | 16.848 |
| ORC | 27.513 | 26.479 | 15.946 | 15.525 |
| Arrow IPC | 27.823 | 27.012 | 16.019 | 15.400 |

Across all 111 Parquet calls, SQL declaration fell from 43.420 to
42.844 ms. Session setup went from 171.409 to 174.903 ms. Context creation
alone took 159.453 ms. The observed changes in declaration are small
relative to variation in execution. Use the tests for ownership and call
counts as evidence of the work removed.
