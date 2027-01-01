# Consume complete paired witnesses as weighted grouped counts

[Timing breakdown](timings.md) · [All 111 requests](cases.csv) ·
[Build and input identities](environment.json) ·
[Replay instructions](../../../../benchmarks/traditional_analytics/query_surface/overall_workload/README.md)

**Drop.** All 444 answers passed. The complete 111-call Parquet workflow
rose by 321.317 ms against G223. Engine time across the four inputs
rose by 1136.633 ms. G223 remains the four-input reference.
One observation per request cannot establish repeatability.

| Input | Prior engine, s | Trial engine, s | Prior SQL through Arrow, s | Trial SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: |
| Parquet | 3.943040 | 4.138733 | 4.341663 | 4.662980 |
| Direct Vortex | 6.920638 | 7.212035 | 7.437812 | 7.859501 |
| ORC | 5.356318 | 5.490441 | 5.742514 | 6.032082 |
| Arrow IPC | 3.400636 | 3.916056 | 3.787801 | 4.428108 |

Revision `544485a279b8dac1119b28132f7b5cbe1c756101` compared with
[Sealed join preparation](../shared-sealed-dimension-matches/README.md). Each input ran once per statement.
The 111 include the independently verified truncating cast for
`monthly_like`. The four-engine comparison uses 109 common answers
and reuses the local Polars, DuckDB and DataFusion results. Session
setup and input preparation are outside the decision clock.

## What the controls show

[Paired report](comparison.md) · [Every comparison](pairs.csv) ·
[Input identities and peak native reservations](paired_resources.json)

The retained engine combines two inequality witnesses in a single
sealed index. A third consumer nevertheless probes the detail rows
again. For an order-independent grouped COUNT of an eligible pair this
trial keeps the first non-NULL identity, whether a second exists, one
identity satisfying the exclusion predicate, its multiplicity and
whether a different qualifying identity exists. Range merges preserve
the distinction between multiple rows and multiple identities.

A group contributes when at least two identities exist and just one
distinct identity qualifies. Evaluate the predicate on the original
population, then send only the contributing key and identity through
the ordinary sealed inner joins. Recover the weight from the same index
for every surviving match. Later dimension restrictions cannot remove
witnesses. Matching dimensions can still duplicate a contribution.
No new lookup table, scan provider or request route is involved.

The binder checks both predicate operands, their types, the correlation
key and the identity through each projection. A fourth source consumer,
order-sensitive output, an independent source, a residual condition,
unsupported validation or an incompatible count keeps ordinary execution.
The batch reader claim is execution-local and precedes consumption.
The signed key population and bounded output pages use native grants.

### Independent controls

- The Rust merge test matched literal existence checks on 37,449
  sequences and 219,345 two-way splits, including NULLs, repeated
  identities and both signed extremes. Additional tests exercised
  missing ordering keys, an independent fourth reader, cancellation,
  retry and release of the backing grants.
- All 320 renamed calls agreed with independent enumeration and G223.
  The eight populations used 24,576 rows each, both predicate
  orientations, changed predicates, different count arguments, one
  and four workers, four inputs and a 64 MiB grant. On 96 calls
  replay fell from 24,576 rows to zero. The other 224 stayed unchanged.
  Recorded replay copies fell from 142,173,600 to 86,262,624 bytes.
  Delivered rows fell from 16,747,030 to 14,388,904 while batch intake
  rose from 6,882,440 to 6,882,610. Peak native reservations decreased
  on 36 calls, increased on 64 and matched on 220. Both maxima were
  11,287,224 bytes. The largest increase was 167,697 bytes.
- In a separate diagnostic build the paired owner accepted 96 of
  the 320 controls. On an independent Q21 population it classified
  1,220,000 keys, sent 164,249 candidates representing 164,278 rows
  into the dimension joins and counted 3,409 rows after them. Those
  counters were removed before timing.

### Independent Q21 controls

The table uses the same ordered fixture series for the installed builds.
Peak reservations include live state from the enclosing session.

| Input | Prior rows delivered | Trial rows delivered | Prior peak bytes | Trial peak bytes |
| --- | ---: | ---: | ---: | ---: |
| Parquet | 10,355,425 | 5,482,319 | 368,752,888 | 368,887,452 |
| Direct Vortex | 10,363,379 | 10,363,379 | 203,803,664 | 204,448,500 |
| ORC | 10,363,379 | 5,482,319 | 342,438,277 | 342,642,053 |
| Arrow IPC | 10,363,379 | 5,482,319 | 335,591,565 | 336,376,469 |

On all three admitted inputs a full 4,881,060-row replay became zero.
Neither side copied a replay buffer. Detached dimension build rows
increased from 593,305 to 601,259. Parquet decoded 7,954 more rows
and requested 47,880 fewer data bytes. The other two admitted inputs
showed no change in those counters. Direct Vortex retained the original
execution because the required validation proof was absent. The shared
engine did not relax that requirement.

Checks included formatting, Clippy for the reader subset, release
features and workspace, 2,055 native tests (six ignored), 66 focused
CLI tests, 3,453 workspace tests and 59 installed public-surface tests.
All 37 repository checks, 26 focused native tests and four preflights
passed. CPU studies remain paused.

### Decision

Q21 engine time fell by 3.719 ms on Parquet. The other 21 TPC-H
requests rose by 72.328 ms and the other 89 by 127.085 ms. Wide scans
also rose even though they cannot use this witness reduction. One
observation cannot attribute the wider movements to the change.
The full 111-call workflow rose by 321.317 ms. Remove the runtime
change and keep G223.

### Parquet workflow by disjoint request set

| Requests | Prior engine, ms | Trial engine, ms | Prior SQL through Arrow, ms | Trial SQL through Arrow, ms |
| --- | ---: | ---: | ---: | ---: |
| Q21 | 76.483 | 72.764 | 77.759 | 74.103 |
| Other TPC-H | 1430.483 | 1502.812 | 1507.138 | 1618.207 |
| Other 89 | 2436.073 | 2563.157 | 2756.765 | 2970.669 |
| All 111 | 3943.040 | 4138.733 | 4341.663 | 4662.980 |

### Complete requests

Subsets overlap. Each row sums engine time for the named whole
requests across the four inputs. Only the last row counts every
request exactly once.

| Query subset across four inputs | Calls | Prior engine, ms | Trial engine, ms |
| --- | ---: | ---: | ---: |
| Paired witnesses | 4 | 396.358 | 381.247 |
| Other repeated consumers | 12 | 1,013.559 | 1,091.636 |
| Other existence tests | 12 | 480.590 | 522.848 |
| Joined pricing | 24 | 2,688.093 | 2,740.222 |
| Two grouped star joins | 8 | 469.909 | 477.891 |
| Two fanout joins | 8 | 513.420 | 500.952 |
| Wide reads | 16 | 432.260 | 632.917 |
| Wide payloads | 12 | 918.025 | 984.727 |
| Joins | 96 | 3,970.637 | 4,056.434 |
| TPC-H | 88 | 7,420.179 | 7,744.136 |
| Grouping | 100 | 3,576.784 | 3,748.683 |
| Top-K | 36 | 1,995.550 | 2,116.593 |
| Lookups | 36 | 1,081.154 | 1,277.458 |
| Filters | 40 | 632.015 | 666.193 |
| Distinct | 20 | 245.647 | 247.433 |
| Sets | 8 | 184.040 | 183.547 |
| Windows | 4 | 82.367 | 83.872 |
| All queries | 444 | 19,620.632 | 20,757.266 |
