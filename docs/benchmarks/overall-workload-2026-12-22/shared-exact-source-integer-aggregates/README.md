# Complete scalar integer aggregates from verified source statistics

[Timing breakdown](timings.md) · [All 111 requests](cases.csv) ·
[Build and input identities](environment.json) ·
[Replay instructions](../../../../benchmarks/traditional_analytics/query_surface/overall_workload/README.md)

**Retain.** All 444 answers matched. Parquet SQL through Arrow fell
by 21.547 ms. ORC engine time fell by 512.669 ms. The four unfiltered
ORC integer sums account for 456.825 ms of this change. Each input
ran once, so the other movements cannot be attributed to the change.

| Input | Prior engine, s | Trial engine, s | Prior SQL through Arrow, s | Trial SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: |
| Parquet | 4.230018 | 4.215122 | 4.630555 | 4.609008 |
| Direct Vortex | 7.121563 | 6.968995 | 7.648125 | 7.487379 |
| ORC | 6.141984 | 5.629315 | 6.528301 | 6.019617 |
| Arrow IPC | 3.651340 | 3.615513 | 4.040052 | 4.008609 |

Revision `233c27769406bf0c37632a0dd7a0906713c5a4f3` compared with
[Typed temporal scans](../shared-typed-temporal-scans/README.md). Each input ran once per statement.
The 111 include the independently verified truncating cast for
`monthly_like`. The four-engine comparison uses 109 common answers
and reuses the local Polars, DuckDB and DataFusion results. Session
setup and input preparation are outside the decision clock.

## What the controls show

The shared planner traces pure, direct column projections to their
original fields. It requires a complete set of facts for the whole
scalar aggregate and a held, unchanged source. The existing typed
aggregate finishes each output, including AVG and empty inputs.
Filters, grouped queries, unsupported types and incomplete evidence
keep the ordinary scan.

- The ORC reader reconciles the file and stripe counts, nullability,
  extrema and signed totals. The [ORC specification](https://orc.apache.org/specification/ORCv1/#column-statistics)
  permits an absent integer sum on overflow. It must remain unknown.
  Flat Parquet groups can prove sums from exact constant bounds and
  counts. Missing or contradictory facts cannot supply a result.
  Direct Vortex keeps its own native metadata provider.
- Two initial regression controls decoded three regions and twelve
  rows on the parent. Independent requests on 98,721 rows compared
  answers at one and four workers on all four inputs. All 56 passed.
  One ORC request over 32 measures went from 360,892 payload bytes
  and 98,721 decoded rows to zero of both. The filtered control still
  read data. Metadata reads remain necessary.
- A separate worker fixture expected a reader even on a proven scalar
  answer. Its original check failed. A revised control checks the
  zero-reader proof and adds an equivalent filtered query requiring
  actual readers. All 144 ordinary and 96 larger requests passed.
  The native profile passed 1,907 checks with six ignored. The CLI
  profile passed 65. Workspace, static, release and installed entry
  checks also passed. CPU measurement remains paused.

| Query subset across four inputs | Calls | Prior engine, ms | Trial engine, ms |
| --- | ---: | ---: | ---: |
| Wide 16 and 32 column sums | 8 | 790.151 | 383.319 |
| Wide 1 and 4 column sums | 8 | 93.904 | 46.594 |
| Two grouped star joins | 8 | 994.868 | 995.335 |
| Two fanout joins | 8 | 541.445 | 538.416 |
| Wide integer Top-K | 12 | 925.415 | 914.771 |
| Joins | 96 | 4,477.531 | 4,461.966 |
| TPC-H | 88 | 7,924.532 | 7,749.351 |
| Grouping | 100 | 3,603.956 | 3,571.846 |
| Top-K | 36 | 2,004.038 | 1,988.210 |
| Lookups | 36 | 1,096.156 | 1,079.747 |
| Wide scans | 16 | 884.055 | 429.913 |
| Filters | 40 | 639.199 | 636.618 |
| Distinct | 20 | 246.701 | 244.163 |
| Sets | 8 | 186.492 | 184.534 |
| Windows | 4 | 82.245 | 82.597 |
| All queries | 444 | 21,144.905 | 20,428.945 |

The first five subsets overlap family rows. One Parquet high-cardinality
group rose by 17.4 ms and a Vortex left join rose by 6.6 ms. The largest
increases on ORC and IPC were 3.8 and 4.2 ms. See the per-call CSV for
all increases and decreases.
