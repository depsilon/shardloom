# Parallel aggregation over join chains

[Full timing tables](timings.md) · [Case clocks](cases.csv) ·
[Build and source identities](environment.json) ·
[Replay instructions](../../../../benchmarks/traditional_analytics/query_surface/overall_workload/README.md)

**Retain `67e7f6445c540e51277ef393841d5a0790f7f818`.** All 444 answers
verified. The Parquet SQL-through-Arrow workflow fell by 0.439889 s
(2.64%) from the [previous reference](../matched-arithmetic/README.md).
That complete workflow determines retention.

| Input | Prior engine, s | Current engine, s | Prior SQL through Arrow, s | Current SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: |
| Parquet | 16.286722 | 15.834497 | 16.676712 | 16.236823 |
| Direct Vortex | 23.002066 | 22.056958 | 23.505404 | 22.575238 |
| ORC | 20.218958 | 20.039308 | 20.597237 | 20.430943 |
| Arrow IPC | 15.278282 | 14.833318 | 15.656183 | 15.222880 |

One coordinator seals the build indexes. Workers borrow the same indexes
and carry match positions through every eligible stage, including repeated
inner matches. Each range updates local state. The coordinator merges in
source order and emits any unmatched build tail once. The expansion bound
uses the input row count and every duplicate-preserving stage. If it cannot
prove safe partial sums, execution stays ordered. Both schedules apply the
same projections and validation rules. Explicit page limits still apply.

| Engine work, s | Parquet before | Parquet after | Direct Vortex before | Direct Vortex after |
| --- | ---: | ---: | ---: | ---: |
| All 24 joins | 2.411692 | 1.377349 | 5.034523 | 3.332484 |
| Two star joins | 1.193706 | 0.377898 | 2.717608 | 1.432872 |
| Two fanout cases | 0.433967 | 0.164819 | 0.750961 | 0.304143 |
| Four mixed text and integer groups | 1.231378 | 1.399764 | 1.656192 | 1.827925 |
| All 22 TPC-H cases | 9.006236 | 9.347356 | 12.357928 | 12.888052 |

Star and fanout rows are subsets of the joins total. All four inputs
improved on joins and lost time on mixed groups and TPC-H. The pass cannot
establish a cause for changes outside the affected operators. Keep these
differences visible when testing build ownership and key reuse.

Each input used one execution per request on the same build, with the
frozen source manifests, original memory and worker limits and five-second
deadline. The 111 include 110 ordinary matches and an independent check of
all 13 buckets for `monthly_like`. The comparison with saved local Polars,
DuckDB and DataFusion results uses 109 common answers. The supplied Linux
results stay separate. Session setup is outside the decision clock.
