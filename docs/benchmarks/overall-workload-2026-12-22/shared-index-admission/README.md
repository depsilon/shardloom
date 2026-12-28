# Admit the complete ordered join index within its memory budget

[Timing breakdown](timings.md) · [All 111 requests](cases.csv) ·
[Build and input identities](environment.json) ·
[Replay instructions](../../../../benchmarks/traditional_analytics/query_surface/overall_workload/README.md)

**Keep `22429d7f8` as a correctness fix.** The generated timing verdict
remains drop. All 444 answers passed. Relative to `c240f2261`, Parquet
used 13.012 ms more from SQL through Arrow. The four inputs together
used 44.180 ms less. These are single observations.

| Input | Prior engine, s | Trial engine, s | Prior SQL through Arrow, s | Trial SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: |
| Parquet | 5.413257 | 5.424747 | 5.814554 | 5.827566 |
| Direct Vortex | 10.157588 | 10.128922 | 10.665859 | 10.642187 |
| ORC | 7.743811 | 7.752907 | 8.131194 | 8.137754 |
| Arrow IPC | 5.076443 | 5.038015 | 5.463394 | 5.423314 |

Revision `22429d7f849dfc9b9b1f393b89badff8e7ff8323` compared with
[shared row extents](../shared-row-extents/README.md). Each input ran once per statement.
The 111 include the independently verified truncating cast for
`monthly_like`. The four-engine comparison uses 109 common answers
and reuses the local Polars, DuckDB and DataFusion results. Session
setup and input preparation are outside the decision clock.

## What the controls show

The required ordered index used the smaller allowance for optional
accelerators. When that check failed, the same join could start a larger
hash table and run out of memory. On the preceding build, two independent
tests reproduced the denial, one for a regular join and one for an
existence test. Both had enough room for a complete index.

Reserve the complete ordered index once, before allocating any part.
Use the key rank itself as the position for unique keys. Store the first
position only for repeated keys. With sparse keys use the sorted signed
values, preserving descending order. The optional index over unordered
positions still needs spare capacity while the worker pages are live.

The fixed test uses 257 keys on a 64-bit host. These sizes are additional
bytes retained by the index after the build input is already charged.

| Keys | Unique or existence | Repeated |
| --- | ---: | ---: |
| Ascending, step 3 | 208 | 2,264 |
| Descending, step 55 | 2,056 | 4,112 |

Each ordinary case succeeds at its exact requirement. One byte less
produces one denial, publishes nothing and returns every credit. The
same probes check earlier matches, a missing key, a null and the final
run. Separate checks cover the full optional allowance and one byte
less, an incorrect split, late key reversals, cancellation and reuse.

The [worker check](../worker-scaling-index-admission/README.md) verified
1,332 calls. Four workers averaged 85.6% and automatic ten averaged
69.0%. Both remain below the target.
