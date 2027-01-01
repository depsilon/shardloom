# Reuse a physical probe’s group after a checked inner join

[Timing breakdown](timings.md) · [All 111 requests](cases.csv) ·
[Build and input identities](environment.json) ·
[Replay instructions](../../../../benchmarks/traditional_analytics/query_surface/overall_workload/README.md)

**Drop.** All 444 answers passed. The complete 111-call Parquet workflow
rose by 72.664 ms against G223. Engine time across the four inputs
rose by 95.120 ms. G223 remains the four-input reference.
One observation per request cannot establish repeatability.

| Input | Prior engine, s | Trial engine, s | Prior SQL through Arrow, s | Trial SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: |
| Parquet | 3.943040 | 4.012865 | 4.341663 | 4.414326 |
| Direct Vortex | 6.920638 | 6.880716 | 7.437812 | 7.405393 |
| ORC | 5.356318 | 5.388585 | 5.742514 | 5.781701 |
| Arrow IPC | 3.400636 | 3.433586 | 3.787801 | 3.829499 |

Revision `d3a4f55829eb5457ffdecb7bef1e4cf72e7d80a2` compared with
[Sealed join preparation](../shared-sealed-dimension-matches/README.md). Each input ran once per statement.
The 111 include the independently verified truncating cast for
`monthly_like`. The four-engine comparison uses 109 common answers
and reuses the local Polars, DuckDB and DataFusion results. Session
setup and input preparation are outside the decision clock.

## What the controls show

[Paired report](comparison.md) · [Every comparison](pairs.csv) ·
[Input identities and peak native reservations](paired_resources.json)

A projected decimal reduction can group by several fields including
a key that cannot lend its backing array to an entire chain. Before
this trial every such probe batch returned to ordinary joined pages.
A physical probe position now determines an ordinal only inside its
immutable input batch. Each other grouped field must come from a
sealed unique inner lookup on that probe alone. Residuals, outer
rows, a nonunique dimension, dependencies on a fanout row and a
declined reservation keep the ordinary join. No source-specific
branch was added.

Validation still covers the complete frame in the original order.
The narrow projected measures run on every match. Only the first
match for each physical probe needs to resolve the grouping fields.
Unrelated probe rows with equal IDs still enter the ordinary full-key
table and compare all attributes. The table owns one representative
per distinct group. No source owner survives just to gather winners.
All completed totals, including those outside the ranked prefix,
still go through the existing finalizer. This does not claim a global
dependency on an undeclared unique customer key.

On the separate Q10 fixture, 31 declined batches became 31 direct
batches. In 72 terminal frames, 93,253 contributions required 31,019
full key resolutions and reused 62,234 ordinals. The other three
checks, Q03, Q16 and Q18, did not use this proof. All four answers
matched. Counts came from a separate build without scoring. The
original joins still performed their probes and validation. The release
control confirmed 232,830 matches, 2,049,146 validated cells and the
same two filters. The independent peak reservation rose from
131,024,206 to 134,787,867 bytes.

The installed builds each matched 192 independent results with one
and four workers on all four inputs under 64 MiB. Sixty requests
used direct grouped contributions for the first time, accounting
for 2,625,804 contributions in 352 batches. The remaining 132 kept
their previous decisions, including the nonunique dimension. No scan
row count or pushed filter count changed. Peak native reservations
fell on 57 calls, rose on nine and matched on 126. Both builds peaked
at 12,413,026 bytes. The largest increase was 19,748 bytes.

The Rust tests cover full-key equality across distinct physical
rows, duplicate keys, checked overflow, cancellation, retry
and reservation release. The focused selection passed 82
tests. The native profile passed 2,055 with six ignored. All 66
focused CLI checks, workspace tests, Clippy and 59 installed package
and public entry checks passed.

Q10 Parquet engine time fell by 0.442 ms. Across four inputs that
query rose by 0.477 ms. The other 21 TPC-H calls and the 89 other
requests both took longer on Parquet. These observations give no
reason to assign the overall difference to one operator. The complete
decision increased, so the runtime change was removed.

### Parquet workflow by disjoint request set

| Requests | Prior engine, ms | Trial engine, ms | Prior SQL through Arrow, ms | Trial SQL through Arrow, ms |
| --- | ---: | ---: | ---: | ---: |
| Q10 | 93.995 | 93.552 | 95.283 | 94.818 |
| Other TPC-H | 1412.972 | 1441.213 | 1489.614 | 1520.189 |
| Other 89 | 2436.073 | 2478.099 | 2756.765 | 2799.320 |
| All 111 | 3943.040 | 4012.865 | 4341.663 | 4414.326 |

### Complete requests

Subsets overlap. Each row sums engine time for the named whole
requests across the four inputs. Only the last row counts every
request exactly once.

| Query subset across four inputs | Calls | Prior engine, ms | Trial engine, ms |
| --- | ---: | ---: | ---: |
| Repeated group fields | 4 | 432.434 | 432.911 |
| Other grouping candidates | 12 | 1,084.969 | 1,067.021 |
| Other dimension chains | 16 | 1,797.260 | 1,803.104 |
| Two grouped star joins | 8 | 469.909 | 471.577 |
| Two fanout joins | 8 | 513.420 | 504.562 |
| Wide reads | 16 | 432.260 | 437.872 |
| Wide payloads | 12 | 918.025 | 924.248 |
| Joins | 96 | 3,970.637 | 3,982.882 |
| TPC-H | 88 | 7,420.179 | 7,440.038 |
| Grouping | 100 | 3,576.784 | 3,614.253 |
| Top-K | 36 | 1,995.550 | 2,001.432 |
| Lookups | 36 | 1,081.154 | 1,085.252 |
| Filters | 40 | 632.015 | 638.806 |
| Distinct | 20 | 245.647 | 248.515 |
| Sets | 8 | 184.040 | 184.144 |
| Windows | 4 | 82.367 | 82.558 |
| All queries | 444 | 19,620.632 | 19,715.752 |
