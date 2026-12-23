# Signed arithmetic on join matches

[Full timing tables](timings.md) · [Case clocks](cases.csv) ·
[Build and source identities](environment.json) ·
[Replay instructions](../../../../benchmarks/traditional_analytics/query_surface/overall_workload/README.md)

**Retain `c9fe8810aa75e02d58bd6cd3af0c6d99d7247de2`.** All four inputs verified
111 answers each. On Parquet the complete SQL-through-Arrow clock fell by
1.265318 s (7.05%) from the [previous reference](../oriented-witnesses/README.md).
Only that clock determines retention. Session setup is separate.

| Input | Prior engine, s | Current engine, s | Prior SQL through Arrow, s | Current SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: |
| Parquet | 17.552101 | 16.286722 | 17.942030 | 16.676712 |
| Direct Vortex | 23.089546 | 23.002066 | 23.597785 | 23.505404 |
| ORC | 21.211813 | 20.218958 | 21.602023 | 20.597237 |
| Arrow IPC | 16.533214 | 15.278282 | 16.911218 | 15.656183 |

The ORC comparison starts at the [retained ORC decoder](../packed-orc/README.md).
This avoids counting the decoder improvement twice. All current columns used
one build, one execution per case and input, the original input manifests,
worker and memory budgets and the five-second limit. Each column includes
110 ordinary comparisons plus the independently verified 13 buckets for
`monthly_like`. The saved local competitor comparison uses the 109 common
answers. The supplied Linux observations stay separate.

The shared join can now pass repeated inner matches to the existing
aggregate in bounded, ordered pages. An earlier join can supply a later
key without treating it as a filter on the original scan. Simple signed
64-bit arithmetic uses the same checked operations as ordinary projection.
An eligible expression is evaluated on matches before state updates.
Identical completed projections share one result. Unmatched outer rows,
selected hidden fields and overflow remain observable. More complex
expressions use the original projection. No query text or benchmark
identifier participates in admission.

The 24 joins took 2.411692 s of Parquet engine time, down from 3.422744 s.
On direct Vortex the same family increased from 4.928658 s to 5.034523 s.
The two star joins rose from 1.381 s to 2.718 s on that input and from
1.038 s to 1.194 s on Parquet. They are the next check for repeated
dimension lookups and payload validation. A single pass measures the
combined change and does not isolate the cost of individual steps.
