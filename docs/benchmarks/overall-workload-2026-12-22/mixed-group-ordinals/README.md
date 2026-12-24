# Reuse group positions across dictionary batches

[Full timing tables](timings.md) · [Case clocks](cases.csv) ·
[Build and source identities](environment.json) ·
[Replay instructions](../../../../benchmarks/traditional_analytics/query_surface/overall_workload/README.md)

**Retain `b5751019d`.** All 444 answers verified. Parquet SQL through
Arrow fell by 0.909286 s (5.88%) from the
[signed membership build](../signed-membership/README.md), retained by
maintainer exception. All four workflows improved in this pass.

| Input | Prior engine, s | Current engine, s | Prior SQL through Arrow, s | Current SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: |
| Parquet | 15.051592 | 14.140587 | 15.451636 | 14.542350 |
| Direct Vortex | 21.299602 | 20.971993 | 21.814640 | 21.487741 |
| ORC | 19.137143 | 18.883209 | 19.521655 | 19.272348 |
| Arrow IPC | 13.723304 | 13.677452 | 14.107851 | 14.062612 |

Each input used one execution per request on the same build, with the
frozen source manifests, original memory and worker limits and five-second
deadline. The 111 include 110 ordinary matches and an independent check of
all 13 buckets for `monthly_like`. The comparison with saved local Polars,
DuckDB and DataFusion results uses 109 common answers. The supplied Linux
results stay separate. Session setup is outside the decision clock.

## How the shared engine reuses work

For a dictionary of text or binary values paired with a bounded integer
key, the row set remembers positions assigned by its exact index. It
matches each incoming label to the original bytes, including when codes
change order or two codes mean the same value. Each row still validates
its code. Unknown labels and integers outside the established range go
through the exact index. NULL has a separate slot on each axis.

The directory owns a bounded label snapshot, translations and positions.
It cannot keep a source buffer alive. Small products use the existing
batch cache. The engine declines the extra directory when its size or
memory checks fail. The same rule serves eligible grouping and DISTINCT
in either key order. It does not change the readers, SQL, DataFrame or
result adapters.

## Evidence and limits

The Parquet rotation test used 65,536 rows in four row groups with 257
labels and 13 integers. For either key order it recorded 3,341 exact
lookups, 3,341 variable hashes and 62,195 cache hits. Separate checks
cover invalid late codes, changed bounds, aliases, cancellation, limited
memory and release. All 40 input, key order and public entry point
combinations produced the exact independent counts and sums.

| Four text and integer groups | Prior engine, s | Current engine, s | Change |
| --- | ---: | ---: | ---: |
| Parquet | 1.309464 | 0.715165 | -45.4% |
| Direct Vortex | 1.719212 | 1.680800 | -2.2% |
| ORC | 1.830364 | 1.778621 | -2.8% |
| Arrow IPC | 1.439053 | 1.416593 | -1.6% |

The four Parquet cases account for 0.594299 s of the engine reduction.
TPC-H also fell by 0.293001 s on Parquet. These single observations do
not establish the cause of the changes elsewhere or which encodings
reached the directory in each scored run. Plain labels, other physical
representations and partial group merges still need separate evidence.
