# Reuse a sealed parent position for bounded composite joins

[Timing breakdown](timings.md) · [All 111 requests](cases.csv) ·
[Build and input identities](environment.json) ·
[Replay instructions](../../../../benchmarks/traditional_analytics/query_surface/overall_workload/README.md)

**Drop.** All 444 answers passed. The complete 111-call Parquet workflow
rose by 56.987 ms against G223. Engine time across the four inputs
rose by 165.863 ms. G223 remains the four-input reference.
One observation per request cannot establish repeatability.

| Input | Prior engine, s | Trial engine, s | Prior SQL through Arrow, s | Trial SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: |
| Parquet | 3.943040 | 3.998038 | 4.341663 | 4.398650 |
| Direct Vortex | 6.920638 | 6.912844 | 7.437812 | 7.438398 |
| ORC | 5.356318 | 5.395747 | 5.742514 | 5.788534 |
| Arrow IPC | 3.400636 | 3.479867 | 3.787801 | 3.876992 |

Revision `4db69b1c04adcad08b7c45bdff25bc4c3b00b2b5` compared with
[Sealed join preparation](../shared-sealed-dimension-matches/README.md). Each input ran once per statement.
The 111 include the independently verified truncating cast for
`monthly_like`. The four-engine comparison uses 109 common answers
and reuses the local Polars, DuckDB and DataFusion results. Session
setup and input preparation are outside the decision clock.

## What the controls show

[Paired report](comparison.md) · [Every comparison](pairs.csv) ·
[Input identities and peak native reservations](paired_resources.json)

A previous equality can provide the physical parent position only when
its exact sealed owner is unique, physically ordered and unchanged.
The second equality must bind the same key to one of two signed key
slots. The build recorded suffixes and bucket starts in encounter order.
Empty buckets remained empty. NULLs, duplicate pairs, reordered parents,
a ninth suffix or a failed optional reservation left the ordinary index
in charge before publication. No extra hash directory was built.

The original draft at `c08cbec3b` passed 192 independent answers but
removed a scan predicate on 12 grouped calls. Each then processed 1,792
or 1,794 additional earlier matches. The revision shared the completed
directory with the existing source filter. Only two compatible signed
fields in their bound order could use it. No timing pass used the draft.

On an independent Q09 input the previous restriction had already reduced
664,000 build rows to 35,540. The revision replaced those 35,540 pair
index entries with 8,885 buckets, four entries per bucket on this input,
under 320,064 bytes of credit including the shared owner. It reused all
261,393 parent positions in 601 pages, made 654,392 suffix comparisons
and matched all 261,393. Q05 and Q20 used their ordinary indexes.
Across all five joined outputs, Q09 still produced 1,306,965 rows,
7,841,790 cells and 4,966,467 decimal cells. This counts all outputs,
unlike the [G229 reusable subset](../shared-join-output-handoff/README.md).
These are separate control counts. They do not identify physical copies,
single out a cost gather or establish that all formats take the same route.

A second independent fixture varied density, order, duplicates, missing
keys, NULLs, bucket sizes, grouping and key order. The installed builds
each returned 192 matching answers on four inputs at one and four workers
within 64 MiB. The 32 eligible calls saved 4,096 Bloom bytes each.
The other 160 kept their build and filter decisions. Across the 192,
the revised build checked 24 fewer earlier matches and 72 fewer cells
with the same final contributions. On the separate instrumented build
these eligible calls made 40,108 pair probes and 106,884 suffix comparisons,
returning 32,928 matches. They used exact key values, with no direct
handoff of parent positions.

Peak reservations fell on 60 calls, increased on 21 and matched on
111. Both builds peaked at 7,235,039 bytes. The largest increase was
90,544 bytes on a reordered build. Tests exercised aliases, shifted
masks, key order, signed extrema, cancellation, refusal before delivery
and lease release. The final focused checks passed 148 tests. The broad
native profile passed 2,055 with six ignored. All 66 focused CLI checks,
workspace tests, lint, package and public entry checks passed.

Q09 saved 5.988 ms of Parquet engine time. Its engine time across the
four inputs fell by 11.261 ms. The remaining TPC-H statements and the
89 other Parquet workflows both rose in this pass. The source filter
and position savings do not justify keeping the runtime change.

### Parquet workflow by disjoint request set

| Requests | Prior engine, ms | Trial engine, ms | Prior SQL through Arrow, ms | Trial SQL through Arrow, ms |
| --- | ---: | ---: | ---: | ---: |
| Q09 | 132.054 | 126.066 | 133.401 | 127.487 |
| Other TPC-H | 1374.913 | 1400.671 | 1451.496 | 1478.973 |
| Other 89 | 2436.073 | 2471.300 | 2756.765 | 2792.189 |
| All 111 | 3943.040 | 3998.038 | 4341.663 | 4398.650 |

### Complete requests

Subsets overlap. Each row sums engine time for the named whole
requests across the four inputs. Only the last row counts every
request exactly once.

| Query subset across four inputs | Calls | Prior engine, ms | Trial engine, ms |
| --- | ---: | ---: | ---: |
| Selective key chain | 4 | 612.040 | 600.779 |
| Same joins without a unique parent | 8 | 657.279 | 661.146 |
| Other dimension chains | 16 | 1,630.857 | 1,644.601 |
| Two grouped star joins | 8 | 469.909 | 484.962 |
| Two fanout joins | 8 | 513.420 | 503.059 |
| Wide reads | 16 | 432.260 | 445.364 |
| Wide payloads | 12 | 918.025 | 930.859 |
| Joins | 96 | 3,970.637 | 3,996.693 |
| TPC-H | 88 | 7,420.179 | 7,472.651 |
| Grouping | 100 | 3,576.784 | 3,613.985 |
| Top-K | 36 | 1,995.550 | 2,008.710 |
| Lookups | 36 | 1,081.154 | 1,096.045 |
| Filters | 40 | 632.015 | 634.710 |
| Distinct | 20 | 245.647 | 249.358 |
| Sets | 8 | 184.040 | 184.981 |
| Windows | 4 | 82.367 | 83.999 |
| All queries | 444 | 19,620.632 | 19,786.496 |
