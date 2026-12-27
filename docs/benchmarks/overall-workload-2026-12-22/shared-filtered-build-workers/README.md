# Use exact signed summaries on filtered join workers

[Timing breakdown](timings.md) · [All 111 requests](cases.csv) ·
[Build and input identities](environment.json) ·
[Replay instructions](../../../../benchmarks/traditional_analytics/query_surface/overall_workload/README.md)

**Retain `2eb8588ea`.** All 444 answers verified. The 111 Parquet
requests improved by 0.907 ms under the SQL-through-Arrow rule. This
single observation is too close to establish a general speedup.
Direct Vortex took 36.537 ms longer. The
[CPU study](../worker-scaling-filters/README.md) uses a separate pass.

| Input | Prior engine, s | Trial engine, s | Prior SQL through Arrow, s | Trial SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: |
| Parquet | 6.282434 | 6.281238 | 6.681169 | 6.680262 |
| Direct Vortex | 10.911303 | 10.950680 | 11.423284 | 11.459821 |
| ORC | 9.227372 | 9.164938 | 9.608829 | 9.548642 |
| Arrow IPC | 5.855394 | 5.821711 | 6.237433 | 6.205719 |

Revision `2eb8588ea5940b802134ee33d195e97c11dae51d` compared with
[shared integer build positions](../shared-integer-build-positions/README.md). Each input ran once per statement.
The 111 include the independently verified truncating cast for
`monthly_like`. The four-engine comparison uses 109 common answers
and reuses the local Polars, DuckDB and DataFusion results. Session
setup and input preparation are outside the decision clock.

## What the controls show

A filtered build used one, four and two workers at those respective
limits. The independent fixture kept all three matching build rows in
the same order and released its input after cancellation. Hidden field
checks that require the row callback still use it.

On both compact signed membership and ordered extrema fixtures,
the build performed zero hash lookups, down from 2,048 and 251.
Merged multiplicities matched exact counts across overlapping ranges,
late outliers, NULLs and signed limits. A small first batch can now
cover a broader domain under the existing headroom check. Completion
keeps at most sixteen bytes of slots per distinct key. Only a summary
that covered every key can supply an exact negative result.

In the independent 21-case controls on each input, Q13 and Q22 each
retained 82,997 exact keys. Neither needed its separate 262,144-byte
Bloom filter. The directory still has its own memory reservation. The
Parquet Q22 fixture read five row groups instead of six.

Engine times for the two scored requests, in milliseconds, are included
in the totals above.

| Input | Prior Q13 | Q13 | Prior Q22 | Q22 |
| --- | ---: | ---: | ---: | ---: |
| Parquet | 90.843 | 64.555 | 95.945 | 71.468 |
| Direct Vortex | 172.228 | 126.294 | 58.266 | 37.812 |
| ORC | 67.742 | 44.291 | 83.344 | 63.998 |
| Arrow IPC | 57.025 | 31.982 | 67.412 | 48.967 |
