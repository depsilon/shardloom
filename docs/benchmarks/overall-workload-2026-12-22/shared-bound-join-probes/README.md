# Bind integer join probes once per page

[Timing breakdown](timings.md) · [All 111 requests](cases.csv) ·
[Build and input identities](environment.json) ·
[Replay instructions](../../../../benchmarks/traditional_analytics/query_surface/overall_workload/README.md)

**Retain `1e8831fc7`.** All 444 answers passed. The 111 Parquet
workflows saved 65.106 ms from SQL declaration through Arrow return.
All four inputs improved, saving 301.555 ms in total. Larger joins
recovered the [previous loss](../shared-small-join-intervals/README.md).
The [CPU check](../worker-scaling-bound-join-probes/README.md) verified
all 1,332 answers. Worker use remains below the 90% objective.

| Input | Prior engine, s | Trial engine, s | Prior SQL through Arrow, s | Trial SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: |
| Parquet | 4.866686 | 4.800388 | 5.271353 | 5.206247 |
| Direct Vortex | 8.206519 | 8.183526 | 8.730538 | 8.712869 |
| ORC | 6.986564 | 6.884027 | 7.382570 | 7.281255 |
| Arrow IPC | 4.466985 | 4.348229 | 4.861999 | 4.744535 |

Revision `1e8831fc70194de8d5fa421f55fe0f60c3c24420` compared with
[Small join intervals](../shared-small-join-intervals/README.md). Each input ran once per statement.
The 111 include the independently verified truncating cast for
`monthly_like`. The four-engine comparison uses 109 common answers
and reuses the local Polars, DuckDB and DataFusion results. Session
setup and input preparation are outside the decision clock.

## What the controls show

The shared join binds how to read a probe key and how to emit matches
once per input page. An unselected, fully present signed column can
supply its values directly. Selected keys, multiple segments and NULL
positions keep their original coordinates and validity. The same
consumer handles existence, exact matches and duplicate lists.

Only a physically consecutive build proves that an entry is its row.
The first occurrence of each distinct key can be consecutive even when
a NULL or duplicate changed the physical positions. Those entries
still consult the original index. A changed key representation still
uses exact typed equality.

A fixture with three descending builds and six probe batches exercised
nine fully present pages. The otherwise identical nullable batches
kept all three missing positions. A second fixture checked cancellation
after the first pair inside a 2,050-row page. No pair was emitted past
the next polling boundary. Both fixtures released the build and its
memory. The segmented control retained duplicate order without using
the unselected slice.

| Join subset across four inputs | Prior engine, ms | Trial engine, ms |
| --- | ---: | ---: |
| Two grouped star queries | 1,507.911 | 1,484.308 |
| Inner joins with 100 build rows | 269.817 | 258.027 |
| Five matches per key | 581.054 | 568.637 |
| 60 larger joins | 2,392.338 | 2,228.352 |
| All 96 standalone joins | 5,225.204 | 5,002.890 |

The larger controls include `join_10k`, `inner_10000`, `inner_100000`,
`inner_1000000`, `inner_1m`, `left_10000` and `left_1000000`. They took
2,273.086 ms on the [build before small intervals](../shared-sampled-group-keys/README.md).
Every input recovered time on the 60 controls. The table sums raw
engine nanoseconds before rounding. These are complete requests and
cannot isolate the contribution of an individual branch.
