# Keep checked join fields through selected parent matches

[Timing breakdown](timings.md) · [All 111 requests](cases.csv) ·
[Build and input identities](environment.json) ·
[Replay instructions](../../../../benchmarks/traditional_analytics/query_surface/overall_workload/README.md)

**Retain.** The 111 Parquet workflows improved by 21.145 ms.
All 444 results matched. The engine total fell from 20.247 to
19.876 s. Much of the difference came from IPC returning near
the [preceding reference](../shared-shared-packed-rank/README.md).

| Input | Prior engine, s | Trial engine, s | Prior SQL through Arrow, s | Trial SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: |
| Parquet | 4.026145 | 4.008104 | 4.428131 | 4.406987 |
| Direct Vortex | 6.941303 | 6.922997 | 7.464531 | 7.446908 |
| ORC | 5.471307 | 5.465513 | 5.860122 | 5.852330 |
| Arrow IPC | 3.808088 | 3.479303 | 4.222040 | 3.866994 |

Revision `51e4349c00a2ce07137de7d9ac1111b21d4ea34c` compared with
[Bound filter terms](../shared-bound-filter-terms/README.md). Each input ran once per statement.
The 111 include the independently verified truncating cast for
`monthly_like`. The four-engine comparison uses 109 common answers
and reuses the local Polars, DuckDB and DataFusion results. Session
setup and input preparation are outside the decision clock.

## What the controls show

[Paired report](comparison.md) · [Every call](pairs.csv) ·
[Input identities and peak native reservations](paired_resources.json)

A join now lends checks on completed matches directly to the next
stage. Only a slice or checked gather of that frame can use them.
Both the fact and the sealed dimension owners have to match. The
earlier stage still checks all its outputs in order, including rows
the next join discards. The child checks new fields, builds selected
keys and measures in their new order and handles unmatched rows.
A gather can omit positions for a source with no remaining consumers.
Even a gather that drops all coordinates checks every parent ordinal.

The existing validation count describes declared cells covered at
each stage, including those certified by the parent. Separate test
counters distinguish rereading a value from reusing its check.

- The parent visited a floating payload 13 times over seven initial
  matches and six surviving matches. The child visited it seven times.
  The native controls vary aliases, duplicate order, changed sources,
  an equally sized sibling frame, an unverified field containing NaN,
  invalid parent ordinals and empty coordinate demand. Dropping unused
  coordinates reduced the grant in the gather test and the last owner
  returned it. All 335 focused tests passed.
- All 192 held-out join chains and 48 grouped joins at 64 MiB
  matched the parent in results, match rows, validated cells and
  aggregate rows. Maximum native reservations stayed at 9,764,153
  and 21,667,041 bytes respectively. All 55 validation stages passed,
  including 1,977 selected native tests with six ignored, the workspace,
  CLI, installed package and public entry points.
- IPC engine time was 3.501, 3.808 and 3.479 s on the three successive
  builds. Of 111 IPC calls, 94 improved against the immediate parent
  and 47 against the preceding reference. The median change against
  that earlier build was +0.080 ms. This single pass cannot attribute
  the broad rebound to the join changes. The two grouped star queries
  together improved by 3.947 ms versus the parent. The five-join case
  took 8.574 ms longer. These observations overlap family totals.

| Query subset across four inputs | Calls | Prior engine, ms | Trial engine, ms |
| --- | ---: | ---: | ---: |
| Date bounds and paired comparisons | 4 | 316.951 | 311.499 |
| Other selective joins | 16 | 1,751.892 | 1,721.657 |
| Selective key chain | 4 | 615.894 | 624.468 |
| Two grouped star joins | 8 | 640.155 | 636.208 |
| Two fanout joins | 8 | 511.929 | 501.418 |
| Other grouped dimension joins | 8 | 399.068 | 384.824 |
| Mixed range and membership joins | 4 | 461.025 | 441.910 |
| Paired text alternatives | 4 | 363.201 | 363.471 |
| Wide integer Top-K | 12 | 939.264 | 921.743 |
| Joins | 96 | 4,197.511 | 4,136.897 |
| TPC-H | 88 | 7,544.801 | 7,446.790 |
| Grouping | 100 | 3,651.799 | 3,611.786 |
| Top-K | 36 | 2,047.468 | 2,001.592 |
| Lookups | 36 | 1,137.739 | 1,091.395 |
| Wide scans | 16 | 506.696 | 431.092 |
| Filters | 40 | 640.195 | 639.346 |
| Distinct | 20 | 249.153 | 246.769 |
| Sets | 8 | 187.412 | 186.253 |
| Windows | 4 | 84.069 | 83.997 |
| All queries | 444 | 20,246.842 | 19,875.918 |
