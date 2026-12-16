# Exact joins and ordered output · December 15, 2026

**All 489 requests passed. Advance both engine references** under the
[complete-cohort rule](../../skills/benchmarking.md). For the first time in
this comparison series, 54 membership and outer join requests passed source
positions directly to grouping. The five-million-row windows also reduced
the rows sent through final ordering validation to 31. All six million-row
LEFT joins took longer, including two on IPC where worker counts stayed
the same.

## Engine execution

Each total sums one `engine_execution_seconds` reading per request on
the [previous integration](../native-requests-shared-engine-2026-12-15/README.md)
(`b11de4c1d`) and the measured integration (`bd5131d7e`). The 12 additional
interface checks stay outside both totals. The prepared cohort starts from
existing Vortex files.

| Input | Requests | Previous seconds | Current seconds | Change | Faster / slower |
| --- | ---: | ---: | ---: | ---: | ---: |
| Arrow IPC | 159 | 11.954906827 | 9.124639196 | −23.67% | 90 / 69 |
| Parquet | 159 | 12.519980585 | 9.807772967 | −21.66% | 83 / 76 |
| **Same files combined** | **318** | **24.474887412** | **18.932412163** | **−22.65%** | **173 / 145** |
| **Prepared Vortex** | **159** | **22.940650539** | **16.263374208** | **−29.11%** | **90 / 69** |

The two complete cohorts saved 5.542475249 s and 6.677276331 s respectively.
The individual increases sum to 0.442829170 s and 0.451891168 s.
[Every observation](observations.csv) remains in the comparison. A single
combined observation cannot isolate a component's effect or establish
run-to-run variation.

## Which work changed

### Join positions

The [join counters](work.csv) report at least one direct batch for 97
requests, up from 43 including the interface controls. The 54 additions
cover semi, anti, both LEFT requests, right outer and full outer joins at
three scales on three inputs. All nine duplicate fanout controls still
declined direct grouping. The historical strategy label printed on this
build mentioned inner joins even when the counters showed other work.
Use counters and the bound declaration to identify the actual operation.

| Newly direct requests | Requests | Direct batches | Positions reaching grouping | Previous engine seconds | Current engine seconds |
| --- | ---: | ---: | ---: | ---: | ---: |
| Same files | 36 | 6,688 | 13,022,204 | 3.776562831 | 2.152879668 |
| Prepared Vortex | 18 | 3,246 | 6,511,102 | 4.818092919 | 2.768008417 |

An unmatched build row can still arrive through finalization. Direct
position counts exclude these rows. The largest prepared join (slot 791)
fell from 6.341903291 s to 4.565279584 s. Its 4,901,137 matches still
owed 63,714,781 logical cell checks. Those counts cannot tell how many
physical visits or decodes occurred.

### Ordered results

The [ordering counters](operator-work.csv) identify rows validated by the
final ordering step. Each large window still computed its frames and each
large grouping still established its groups before returning 31 results.
The table gives engine seconds for the whole request.

| Request | Prefix rows validated per input, before → after | IPC seconds | Parquet seconds | Prepared Vortex seconds |
| --- | ---: | ---: | ---: | ---: |
| Window | 5,000,000 → 31 | 2.043167 → 0.721275 | 2.048694 → 0.722697 | 2.015684 → 0.694245 |
| High-cardinality group | 3,161,324 → 31 | 1.152566 → 0.967817 | 1.404829 → 1.198559 | 1.359407 → 1.196493 |

On each build, 471 requests reported ordering data. The 18 blanks on
Vortex denote missing observations. A reported zero means no recorded
work. Where the projected-field section is absent, use the join certificate
in the work tables for the corresponding counters.

### Regressions to investigate

The million-row entity and product LEFT joins increased from 0.665285249 s
to 0.959951415 s on the same files (slots 533, 666, 669, 681), and from
0.823920458 s to 1.085881251 s on prepared Vortex (705 and 707).
All 12 newly direct million-row Parquet and Vortex joins reported an
operator width of one, previously two. Some of these requests got faster.
All six equivalent IPC calls already reported one. The width records an
admitted grant. It cannot establish simultaneous activity or explain the
IPC increases. Check nullable selections and exact ordered reduction
independently.

## Public collection

The `collect()` clock starts after lazy declaration and includes API
overhead. The archived Polars 2.1.0 adapter has no comparable engine clock.
Each partner uses the same input files. The prepared and interface requests
have no equivalent saved partner.

| Input | Previous ShardLoom seconds | Current ShardLoom seconds | Saved Polars seconds | ShardLoom faster |
| --- | ---: | ---: | ---: | ---: |
| Arrow IPC | 12.688530 | 9.858208 | 2.328354 | 11 / 159 |
| Parquet | 13.501636 | 10.789583 | 2.042557 | 3 / 159 |
| **Same files combined** | **26.190166** | **20.647791** | **4.370911** | **14 / 318** |
| Prepared Vortex | 23.744190 | 17.065769 | — | — |

ShardLoom took 4.72 times as long on the same files, down from 5.99.
Grouping (4.508026 s), joins (4.394837 s) and windows (2.555781 s)
accounted for 70.40% of the 16.276880 s net difference. Multiway joins
remain a separate family. These public times do not determine engine
acceptance.

## Verify without executing queries

```sh
python3.13 -IB docs/benchmarks/native-requests-join-output-2026-12-15/verify.py
```

The [verifier](../verify_native_requests.py) reconciles the frozen 807
slots, both engine references, saved partners, changed direct batches,
duplicate controls, ordering rows and admitted worker counts. The
[receipt](receipt-audit.json) refers to the original run in `previous`.
The [comparison](comparison.json) and work tables use the immediately
preceding integration for `prior`. The two earlier failures at 789 and
792 retain their [missing measurements](../native-requests-2026-12-13/observations.csv).
Both slots passed here.

All 10,311 result rows passed the independent SQLite checks. Two variance
results differed by digest within the original tolerance. All 159
[answer groups](surface-audit.json) agreed on schema and rows across
inputs. CLI SQL, Python SQL, typed relations, DataFrame and embedded
workflow agreed on each small Parquet join, top-k and window control,
including 121 common execution fields. The run recorded no external
execution, spill or denied reservation.

## Reproduction boundary

Use the [declarations](../native-requests-2026-12-13/requests.json) and
[original procedure](../native-requests-integrated-2026-12-13/README.md#how-to-reproduce-the-comparison).
The [manifest](requests.json) pins the exact local source tree, component
heads, runtime digests and checks. The release executables used that tree.
Two stale test assertions about outer joins were corrected on a test-only
child and the same native test inventory passed with 42 ignored. The
later diagnostic wording correction and any subsequent worker changes
are outside this measurement. Hosted commit IDs may differ.

The original order, two threads, 2 GiB grant, process guard and deadlines
were preserved. No request was retried. Filesystem caches were uncontrolled.
Query replay requires the original inputs, matching runtime and separate
approval. This comparison establishes no competitive claim.
