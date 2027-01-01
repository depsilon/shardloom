# Reusing checked columns across adjacent joins

[Timing breakdown](timings.md) · [All 111 requests](cases.csv) ·
[Build and input identities](environment.json) ·
[Replay instructions](../../../../benchmarks/traditional_analytics/query_surface/overall_workload/README.md)

**Drop.** All 444 answers passed. The complete 111-call Parquet workflow
rose by 25.735 ms against G223. Engine time across four inputs
fell by 133.040 ms. G223 remains the four-input reference. The run used one
observation per request and does not establish repeatability.

| Input | Prior engine, s | Trial engine, s | Prior SQL through Arrow, s | Trial SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: |
| Parquet | 3.943040 | 3.964848 | 4.341663 | 4.367397 |
| Direct Vortex | 6.920638 | 6.785182 | 7.437812 | 7.302106 |
| ORC | 5.356318 | 5.365238 | 5.742514 | 5.756679 |
| Arrow IPC | 3.400636 | 3.372324 | 3.787801 | 3.770478 |

Revision `e05919d7959ce1471f8d9166aa00e19892c84cbc` compared with
[Sealed join preparation](../shared-sealed-dimension-matches/README.md). Each input ran once per statement.
The 111 include the independently verified truncating cast for
`monthly_like`. The four-engine comparison uses 109 common answers
and reuses the local Polars, DuckDB and DataFusion results. Session
setup and input preparation are outside the decision clock.

## What the controls show

[Paired report](comparison.md) · [Every comparison](pairs.csv) ·
[Input identities and peak native reservations](paired_resources.json)

The old ordered-prefix test tried to avoid writing row ordinals. This
trial leaves the checked match generator in place. The ordinary join
consumer can pass its predecessor's output by reference only inside the
sealed callback. The next probe must receive that same immutable page
on the same live grant. The generated take must prove every identity
position, or the existing ordered membership prefix must cover the
entire page. A duplicate paired with a miss preserves the length without
satisfying this proof. The exact leaf type, nullability and extent must
also match. Integers, approved temporal storage, decimal, text and binary
are eligible. Other payloads keep the original selection and validation.

The separate reduced Parquet fixtures counted these transfers. A cell
is one value at one handoff. Repeated transfers of the same value across
different stages each count once. These counts do not measure bytes or
time saved on the scored inputs.

| Shape | Reused values | Of which decimals |
| --- | ---: | ---: |
| Q03 | 0 | 0 |
| Q05 | 29,065 | 23,252 |
| Q07 | 153,424 | 76,712 |
| Q08 | 52,187 | 27,228 |
| Q09 | 5,227,860 | 3,920,895 |
| Q10 | 746,024 | 279,759 |
| Q18 | 0 | 0 |
| Total | 6,208,560 | 4,327,846 |

All seven answers matched. A different grant, a substituted page, a
partial batch and an equal-length duplicate/miss selection rejected
reuse. Tests checked hidden precision failures, cancellation and credit
release after the last alias. The five public surfaces checked the same
two joins with reordered unique and duplicate builds on all four inputs.
The independent 64 MiB controls combined eight distributions, inner and
left joins, with and without a final selection, one and four workers
and four inputs. Both builds matched 256 expected results each. All
controls checked the external execution flags.

The existing seal can map a dimension through a compact integer table,
but the next position owner still needs explicit ordinals. The separate
flat case mapped 146,616 positions. The most expensive seven join
controls did not reach this expansion. In Q10 the grouped consumer
needed customer fields from a deferred source. With no complete proof
that the key determines all those fields, dropping them until the final
20 winners would change validation or grouping. The trial kept that
boundary intact.

Peak native reservations fell in 66 calls, rose in 16 and matched in
174. The largest decrease was 374,219 bytes on `skew-vortex-4-innerall`.
The largest increase was 67,001 bytes on `skew-vortex-4-leftall`.
Both builds peaked at 9,091,186 bytes across these controls. These are
observed reservations within the execution budget.

The five whole-page chains fell by 124.858 ms in engine time across 20
requests. The other 68 TPC-H requests fell by 27.326 ms. The 356
synthetic calls rose by 19.144 ms. On Parquet the five chains used
29.469 ms less and the remaining 106 statements used 51.277 ms more.
The largest Parquet increases were skewed join_10k (4.077 ms), Q18
(3.260 ms) and Q01 (2.507 ms). Whole requests include unrelated work
and cannot attribute the losses to a specific operator. The measured
commit preserves the runtime changes and tests. Both were removed
from the retained source.

### Complete requests

Subsets overlap. Each row sums engine time for the named whole
requests across the four inputs. Only the last row counts every
request exactly once.

| Query subset across four inputs | Calls | Prior engine, ms | Trial engine, ms |
| --- | ---: | ---: | ---: |
| Seven independent join controls | 28 | 3,146.688 | 3,001.112 |
| Five whole-probe chains | 20 | 2,229.694 | 2,104.836 |
| Carried decimal chain | 4 | 612.040 | 570.513 |
| Completed customer ranking | 4 | 432.434 | 418.973 |
| Other chained orders | 12 | 1,185.219 | 1,115.351 |
| No whole-page handoff | 8 | 916.994 | 896.276 |
| Two grouped star joins | 8 | 469.909 | 472.107 |
| Two fanout joins | 8 | 513.420 | 503.894 |
| Other grouped dimension joins | 8 | 382.824 | 380.978 |
| Mixed range and membership joins | 4 | 453.862 | 445.329 |
| Paired text alternatives | 4 | 359.495 | 330.956 |
| Wide integer Top-K | 12 | 918.025 | 922.581 |
| Joins | 96 | 3,970.637 | 3,973.630 |
| TPC-H | 88 | 7,420.179 | 7,267.995 |
| Grouping | 100 | 3,576.784 | 3,594.016 |
| Top-K | 36 | 1,995.550 | 1,993.864 |
| Lookups | 36 | 1,081.154 | 1,073.430 |
| Wide scans | 16 | 432.260 | 435.596 |
| Filters | 40 | 632.015 | 634.849 |
| Distinct | 20 | 245.647 | 248.474 |
| Sets | 8 | 184.040 | 183.463 |
| Windows | 4 | 82.367 | 82.276 |
| All queries | 444 | 19,620.632 | 19,487.592 |
