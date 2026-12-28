# Reuse ordered key boundaries in shared join builds

[Timing breakdown](timings.md) · [All 111 requests](cases.csv) ·
[Build and input identities](environment.json) ·
[Replay instructions](../../../../benchmarks/traditional_analytics/query_surface/overall_workload/README.md)

**Drop `39702f4e9` as a performance change.** All 444 answers passed.
The 111 Parquet workflows took 5.855 s, up 40.666 ms from `c240f2261`.
Direct Vortex took 95.425 ms less, ORC took 9.328 ms more and IPC took
35.726 ms less. The four inputs together took 29.994 s, down 81.158 ms.
The [prior reference](../shared-row-extents/README.md) stands.

| Input | Prior engine, s | Trial engine, s | Prior SQL through Arrow, s | Trial SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: |
| Parquet | 5.413257 | 5.454265 | 5.814554 | 5.855220 |
| Direct Vortex | 10.157588 | 10.056423 | 10.665859 | 10.570433 |
| ORC | 7.743811 | 7.748206 | 8.131194 | 8.140522 |
| Arrow IPC | 5.076443 | 5.036280 | 5.463394 | 5.427668 |

Revision `39702f4e9bf32afce5cd6209bb6d5c5904fa80c5` compared with
[shared row extents](../shared-row-extents/README.md). Each input ran once per statement.
The 111 include the independently verified truncating cast for
`monthly_like`. The four-engine comparison uses 109 common answers
and reuses the local Polars, DuckDB and DataFusion results. Session
setup and input preparation are outside the decision clock.

## What the controls show

Each worker checked signed integer keys in their original order. Where
adjacent duplicates justified storing boundaries, the worker marked each
new key with one bit. The caller reconciled a repeated key at each
worker boundary and visited only starts during final assembly. A
missing page discarded the entire mask. The rank directory used
32-bit starts when the last source position fit. Long duplicate runs
were counted during assembly.

In the native fixture the final pass visited 261 keys across 1,353
rows, including a run of 512 rows spanning three workers. Forward
and reverse order, sparse signed extremes, missing proof, cancellation,
late NULLs, gaps, repeated matches and outer completion passed. A
synthetic boundary checked the last 32-bit offset and the next one.
These are work and storage checks.

The CPU receipts show smaller ordered indexes on Q03, Q05, Q10 and
Q18 in each format. For Q05 and Q18, the reported directory size
fell from 11,205,008 bytes to 6,225,008 bytes per request. The four
Parquet requests together took 26.689 ms less from SQL through Arrow.
The other 107 requests took 67.355 ms more. Single observations
cannot assign a cause to differences outside the measured change.

The [worker check](../worker-scaling-ordered-key-proofs/README.md)
verified 1,332 answers. Four workers averaged 85.8% and automatic ten
averaged 69.2%. The CPU target remains open.

The tight-grant test exposed a separate admission defect. An exact
directory can cost less than the indispensable hash table even when
the optional allowance is smaller than the directory. Preserve a test
that fails under pressure on the reference. Handle that correction
independently of the performance decision.
