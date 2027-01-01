# Use selective detail weights for conditional join measures

[Timing breakdown](timings.md) · [All 111 requests](cases.csv) ·
[Build and input identities](environment.json) ·
[Replay instructions](../../../../benchmarks/traditional_analytics/query_surface/overall_workload/README.md)

**Drop.** All 444 answers passed. The complete 111-call Parquet workflow
rose by 86.086 ms against G223. Engine time across the four inputs
rose by 329.273 ms. G223 remains the four-input reference.
One observation per request cannot establish repeatability.

| Input | Prior engine, s | Trial engine, s | Prior SQL through Arrow, s | Trial SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: |
| Parquet | 3.943040 | 4.026775 | 4.341663 | 4.427749 |
| Direct Vortex | 6.920638 | 6.947337 | 7.437812 | 7.471388 |
| ORC | 5.356318 | 5.485007 | 5.742514 | 5.880261 |
| Arrow IPC | 3.400636 | 3.490785 | 3.787801 | 3.882299 |

Revision `bbded9aa0a3b18e0a97147db7ae2d159d848c26c` compared with
[Sealed join preparation](../shared-sealed-dimension-matches/README.md). Each input ran once per statement.
The 111 include the independently verified truncating cast for
`monthly_like`. The four-engine comparison uses 109 common answers
and reuses the local Polars, DuckDB and DataFusion results. Session
setup and input preparation are outside the decision clock.

## What the controls show

[Paired report](comparison.md) · [Every comparison](pairs.csv) ·
[Input identities and peak native reservations](paired_resources.json)

The regular join owner validated and retained its right input before
reading any filtered details. For a pure inner equality on signed keys,
a single detail grouping field and one or two exact conditional sums
over the same build field, the trial bounded the detail prefix by bytes,
available credit and one eighth of the build rows. A broad prefix caused
the ordinary build to index the retained records and consume that prefix
before further rows. Both branches used the existing join and aggregate
owners. The change did not touch any reader.

For a selective prefix, the existing group table interned exact pairs
of key and group. A witness for each key accumulated total and TRUE
matches from the retained build. An ascending lookup could resume exact
membership on the first reversal. The reducer applied the checked pair
weight in first matched order. A NULL condition contributed zero but
still created the matched group. A required duplicate remained a real
contribution.

### What the smaller index cost

The independent Q12 detail scan returned 25,199 rows. On the unscored
trace they made 24,383 distinct pairs and 23,651 keys. The full build
still had 1,220,000 rows. The release control on three inputs verified
25,199 contributions and 50,398 logical cells. The ordinary index had
already proved the build ordered. The new directory reduced its size
but reversed the number of rows needing a lookup. It also held the
right records while recording detail, building two directories and
calculating group contributions. No operator timers isolate their
individual costs.

| Independent control | Prior indexed keys | Trial indexed keys | Prior peak grant, bytes | Trial peak grant, bytes |
| --- | ---: | ---: | ---: | ---: |
| Parquet | 1,220,000 | 23,651 | 131,024,206 | 131,666,516 |
| Direct Vortex | 1,220,000 | 1,220,000 | 124,567,467 | 124,553,111 |
| ORC | 1,220,000 | 23,651 | 122,255,511 | 121,548,285 |
| IPC | 1,220,000 | 23,651 | 121,793,504 | 122,362,544 |

The direct Vortex control kept the ordinary join. On the scored
requests Q12 engine time rose by 36.031 ms on Parquet, 102.749 ms on
ORC and 83.433 ms on IPC. It fell by 1.750 ms on direct Vortex.
Do not repeat this reversal merely to shrink a directory. A future
proof would need to eliminate the retained-side pass or avoid the
extra probes against an already ordered build.

### Independent controls

Both installed builds matched all 192 scalar answers under 64 MiB at
one and four workers. Cases covered reversed inputs, no matches,
duplicate labels, skew, NULLs, broad selections and an ineligible
mixed expression. The first generator used a stride divisible by
its group count. Its separate checks were preserved. The corrected
generator exercised 13 varying labels plus the NULL and two special
groups where present. For 90 admitted calls, 4,465,170 indexed keys
became 129,888 with 440,748 logical matches. The other 102 retained
their indexed counts. Peak reservations fell on 25, rose on 94
and tied on 73. The largest observed peak rose from 10,048,983 to
11,700,290 bytes. All external-engine and fallback flags were false.

The native checks covered a build reversal after the cursor passed the
last key, duplicate weights, unmatched first occurrences, all-zero
matched groups, count overflow, cancellation, refund and retry.
The feature run passed 2,105 tests with seven ignored. The workspace
passed 3,453 tests. All 66 focused CLI and 59 installed checks passed.
All four preflights and answer checks passed. CPU studies remain paused.

### Parquet workflow by disjoint request set

| Requests | Prior engine, ms | Trial engine, ms | Prior SQL through Arrow, ms | Trial SQL through Arrow, ms |
| --- | ---: | ---: | ---: | ---: |
| Q12 | 58.578 | 94.608 | 59.647 | 95.705 |
| Other TPC-H | 1448.389 | 1462.216 | 1525.250 | 1540.689 |
| Other 89 | 2436.073 | 2469.951 | 2756.765 | 2791.355 |
| All 111 | 3943.040 | 4026.775 | 4341.663 | 4427.749 |

### Complete requests

Subsets overlap. Each row sums engine time for the named whole
requests across the four inputs. Only the last row counts every
request exactly once.

| Query subset across four inputs | Calls | Prior engine, ms | Trial engine, ms |
| --- | ---: | ---: | ---: |
| Conditional join | 4 | 311.660 | 532.122 |
| Existence controls | 8 | 312.616 | 314.357 |
| Other dimension chains | 24 | 2,688.093 | 2,709.643 |
| Two grouped star joins | 8 | 469.909 | 483.292 |
| Two fanout joins | 8 | 513.420 | 498.155 |
| Wide reads | 16 | 432.260 | 427.513 |
| Wide payloads | 12 | 918.025 | 924.841 |
| Joins | 96 | 3,970.637 | 3,966.641 |
| TPC-H | 88 | 7,420.179 | 7,707.447 |
| Grouping | 100 | 3,576.784 | 3,613.914 |
| Top-K | 36 | 1,995.550 | 1,998.224 |
| Lookups | 36 | 1,081.154 | 1,082.416 |
| Filters | 40 | 632.015 | 639.109 |
| Distinct | 20 | 245.647 | 246.827 |
| Sets | 8 | 184.040 | 184.355 |
| Windows | 4 | 82.367 | 83.460 |
| All queries | 444 | 19,620.632 | 19,949.905 |
