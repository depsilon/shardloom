# Share the operation's worker grant

[Timing breakdown](timings.md) · [All 111 requests](cases.csv) ·
[Build and input identities](environment.json) ·
[Replay instructions](../../../../benchmarks/traditional_analytics/query_surface/overall_workload/README.md)

**Keep the correctness fix.** The original timing rule produced a loss of
110.507 ms from SQL through Arrow. That observation stays in the report.
The maintainer clarified that verified fixes stay independently of the
optimization cutoff. This build is the parent for subsequent trials.

| Input | Prior engine, s | Trial engine, s | Prior SQL through Arrow, s | Trial SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: |
| Parquet | 7.077431 | 7.170469 | 7.473341 | 7.583848 |
| Direct Vortex | 12.069417 | 12.086752 | 12.575491 | 12.606677 |
| ORC | 10.508607 | 10.666986 | 10.893379 | 11.072793 |
| Arrow IPC | 6.730806 | 6.985565 | 7.112606 | 7.399493 |

Revision `bd8e1a045eeef8c2495a28262d26a247d141483f` compared with
[shared prefix workers](../shared-prefix-workers/README.md). Each input ran once per statement.
The 111 include the independently verified truncating cast for
`monthly_like`. The four-engine comparison uses 109 common answers
and reuses the local Polars, DuckDB and DataFusion results. Session
setup and input preparation are outside the decision clock.

## What the controls show

An independent aggregate test failed before the change. Reopening the
same input with one worker still admitted four. One, two and four workers
now follow the current grant. Temporary provider drivers start only when
a scan needs data. Three metadata and pruning tests require zero drivers.
A lease covers nested callbacks until the last worker has joined. Errors,
cancellation and subsequent calls are tested.

The installed package also checked a wider session followed by narrower
requests and a return to the session default. SQL and DataFrame calls use
the same execution owner. Separate fixtures check sparse reads and ordering,
decimal grouping and join output across the public surfaces and four inputs.
Formatting, Clippy, 3,453 workspace tests, 1,212 native tests, 65 CLI tests,
37 repository checks and the installed package checks passed. The native
selection reported five ignored tests.

The [separate scaling study](../worker-scaling/README.md) records 1,332
requests and 72 sessions on this revision. It includes resource evidence
and does not change the timing observation above. No rival was rerun.
