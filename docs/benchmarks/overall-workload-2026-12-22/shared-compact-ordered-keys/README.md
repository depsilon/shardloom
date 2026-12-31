# Choose the smaller complete ordered join index

[Timing breakdown](timings.md) · [All 111 requests](cases.csv) ·
[Build and input identities](environment.json) ·
[Replay instructions](../../../../benchmarks/traditional_analytics/query_surface/overall_workload/README.md)

**Drop the general policy.** All 444 answers matched. Q09 used
28.850 ms less engine time across four inputs. The 111 Parquet
workflows took 18.316 ms more. The smaller allocation remains
worth checking separately when a key array cannot fit.

| Input | Prior engine, s | Trial engine, s | Prior SQL through Arrow, s | Trial SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: |
| Parquet | 4.053979 | 4.070853 | 4.451159 | 4.469475 |
| Direct Vortex | 6.891611 | 6.894243 | 7.411299 | 7.410456 |
| ORC | 5.528202 | 5.530144 | 5.913700 | 5.913870 |
| Arrow IPC | 3.541357 | 3.523468 | 3.929952 | 3.908782 |

Revision `035b8a1df55913916372f321ee02d0d782a449b2` compared with
[Complete dimension matches](../shared-complete-dimension-matches/README.md). Each input ran once per statement.
The 111 include the independently verified truncating cast for
`monthly_like`. The four-engine comparison uses 109 common answers
and reuses the local Polars, DuckDB and DataFusion results. Session
setup and input preparation are outside the decision clock.

## What the controls show

For a complete ordered domain the candidate compared the exact
allocations for sorted integer keys and a ranked bitmap. Both layouts
keep the same duplicate offsets and physical row order. A bitmap
would have to save half the key bytes under the prior policy. The
candidate chose it whenever it used fewer bytes. The rules for
speculative worker storage stayed unchanged.

- Two tests reproduced the memory boundary on the parent. For
  257 keys separated by 19, the parent requested 2,056 key bytes
  when the bitmap needed 1,232. Test the rejected allocation separately
  from a general preference for a smaller index. The candidate passed
  exact grants, one byte short, signed limits, partial words, duplicate
  order, existence and cancellation checks.
- Both builds passed 288 independent cases with one and four workers
  on four inputs at 64 MiB. The cases covered inner and left joins,
  ascending, descending and repeated keys, NULLs and earlier filters.
  All build key counts and ordered row counts agreed. Across 48
  cases at each spacing, index storage fell by 624,000 bytes at 19
  and 336,000 bytes at 25. Spacings 1, 3, 32 and 61 were unchanged.
  Both builds peaked at 9,593,892 reserved bytes on that fixture.
- On a separate six-table join each input indexed 1,272,750 keys.
  Combined directory bytes on each fell from 1,291,080 to 1,261,504.
  Native reservations still moved in both directions. Parquet rose
  from 136,299,362 to 136,695,562 bytes.
- All 49 validation stages passed, including workspace checks, 1,966
  native tests with six ignored, 66 runtime tests and 75 public checks.
  The focused suite passed 235 tests. CPU measurements stayed paused.

| Query subset across four inputs | Calls | Prior engine, ms | Trial engine, ms |
| --- | ---: | ---: | ---: |
| Filtered keys in a long join chain | 4 | 645.950 | 617.100 |
| Other joins with ordered keys | 20 | 2,151.687 | 2,143.676 |
| Two grouped star joins | 8 | 631.831 | 634.430 |
| Chained date and decimal grouping | 4 | 440.874 | 436.000 |
| Additional grouped join chains | 16 | 1,889.465 | 1,861.137 |
| Date range after row comparisons | 4 | 423.223 | 424.669 |
| Two fanout joins | 8 | 500.388 | 499.559 |
| Other grouped dimension joins | 8 | 411.253 | 395.640 |
| Mixed range and membership joins | 4 | 445.198 | 447.372 |
| Other multi-input reductions | 32 | 3,552.694 | 3,523.568 |
| Paired text alternatives | 4 | 363.893 | 368.464 |
| Other grouped join chains | 12 | 1,525.572 | 1,492.673 |
| Wide integer Top-K | 12 | 928.825 | 924.549 |
| Joins | 96 | 4,152.080 | 4,139.859 |
| TPC-H | 88 | 7,589.158 | 7,587.054 |
| Grouping | 100 | 3,590.052 | 3,610.138 |
| Top-K | 36 | 2,003.595 | 2,006.029 |
| Lookups | 36 | 1,086.569 | 1,083.154 |
| Wide scans | 16 | 444.388 | 442.866 |
| Filters | 40 | 635.813 | 635.605 |
| Distinct | 20 | 246.633 | 246.921 |
| Sets | 8 | 183.887 | 183.804 |
| Windows | 4 | 82.975 | 83.279 |
| All queries | 444 | 20,015.149 | 20,018.709 |

Subsets overlap. Q09 improved on each input, including 9.4 ms
on Parquet. The four-input engine total increased by 3.560 ms.
This single pass cannot attribute the unrelated changes to the index.
