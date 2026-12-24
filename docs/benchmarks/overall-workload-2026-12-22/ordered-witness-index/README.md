# Shared ordered keys for scans and existence joins

[Full timing tables](timings.md) · [Case clocks](cases.csv) ·
[Build and source identities](environment.json) ·
[Replay instructions](../../../../benchmarks/traditional_analytics/query_surface/overall_workload/README.md)

**Retain `2a455c58ecb3982ca992473c5ad6c4be83097b96`.** All 444 answers
verified. The complete Parquet workflow fell by 1.069623 s (6.59%)
from the [parallel join build](../shared-match-ranges/README.md).
The same revision also lowered the total on each other input.

| Input | Prior engine, s | Current engine, s | Prior SQL through Arrow, s | Current SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: |
| Parquet | 15.834497 | 14.774039 | 16.236823 | 15.167200 |
| Direct Vortex | 22.056958 | 20.947369 | 22.575238 | 21.454843 |
| ORC | 20.039308 | 18.994547 | 20.430943 | 19.376815 |
| Arrow IPC | 14.833318 | 13.644525 | 15.222880 | 14.023684 |

A keyed existence join can receive the key equality twice, once as a
mandatory key and again in the ON predicate. After binding and checking
the whole expression, remove an exact equality only when it is a
mandatory conjunct of an infallible predicate. Keep OR, casts, fallible
expressions and comparisons without a matching key in their original
scope. This lets the same signed comparison reach the existing minimum
and maximum witness state through SQL, DataFrame and typed plans.

Track signed key order across input batches. A complete gapless build
uses offsets. For sufficiently dense keys with gaps, store a membership
bitmap with a count of preceding keys per word. The count and a popcount
within one word locate the original key. Duplicate payload rows keep their
range starts. An inversion indexes the accumulated witnesses before the
ordinary build continues. The reader and join share one credited owner.
An anti join must retain misses and cannot prune them with this filter.

The regression fixture covers semi and anti joins on four inputs through
five public entry points. Before binder normalization, only the typed
plan reported the ordered index on those inputs. The retained build
reported it on all 40 executions and matched the independent row oracle,
including a key with only null witnesses.

| Engine work, s | Parquet before | Parquet after | Direct Vortex before | Direct Vortex after |
| --- | ---: | ---: | ---: | ---: |
| TPC-H Q21 | 1.267393 | 0.715640 | 1.012349 | 0.570500 |
| All 22 TPC-H cases | 9.347356 | 8.502139 | 12.888052 | 11.968359 |
| All 24 standalone joins | 1.377349 | 1.340901 | 3.332484 | 3.298222 |
| Four mixed text and integer groups | 1.399764 | 1.250929 | 1.827925 | 1.702468 |

Q21 is included in TPC-H. Its engine time fell 43.5% on Parquet,
43.6% on direct Vortex, 43.5% on ORC and 45.2% on IPC. The Parquet
star joins rose from 0.377898 s to 0.385484 s. The build combined
several changes. One pass cannot isolate their contributions or
attribute changes in unrelated groups to the new index.

Each input used one execution per request on the same build, with the
frozen source manifests, original memory and worker limits and five-second
deadline. The 111 include 110 ordinary matches and an independent check of
all 13 buckets for `monthly_like`. The comparison with saved local Polars,
DuckDB and DataFusion results uses 109 common answers. The supplied Linux
results stay separate. Session setup is outside the decision clock.
