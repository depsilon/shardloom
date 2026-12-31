# Fit the required ordered index to the available grant

[Timing breakdown](timings.md) · [All 111 requests](cases.csv) ·
[Build and input identities](environment.json) ·
[Replay instructions](../../../../benchmarks/traditional_analytics/query_surface/overall_workload/README.md)

**Keep the low-memory fix.** Preserve the raw timing verdict of drop.
All 444 answers matched. The 111 Parquet workflows took 31.987 ms
more. Across the four inputs engine time rose by 125.996 ms.
The change corrects a refusal when an exact index fits the grant.

| Input | Prior engine, s | Trial engine, s | Prior SQL through Arrow, s | Trial SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: |
| Parquet | 4.053979 | 4.082475 | 4.451159 | 4.483146 |
| Direct Vortex | 6.891611 | 7.007396 | 7.411299 | 7.525951 |
| ORC | 5.528202 | 5.538974 | 5.913700 | 5.925806 |
| Arrow IPC | 3.541357 | 3.512300 | 3.929952 | 3.903620 |

Revision `f21511ff1b34f128138d0f625cd3c5d5d9429704` compared with
[Complete dimension matches](../shared-complete-dimension-matches/README.md). Each input ran once per statement.
The 111 include the independently verified truncating cast for
`monthly_like`. The four-engine comparison uses 109 common answers
and reuses the local Polars, DuckDB and DataFusion results. Session
setup and input preparation are outside the decision clock.

## What the controls show

The previous build could reject 257 ordered signed keys spaced
19 apart. It requested 2,056 bytes even though the same keys fit
a 1,232-byte bitmap with counts. This fix concerns the completed
index. Speculative worker storage keeps its original density rule.

The ordinary directory and all duplicate offsets must fit a single
grant. If that reservation is unavailable, compare the full sizes,
including the final partial word, before asking the memory pool to
reclaim optional storage. Only a granted index can become visible.
The bitmap preserves the ordinal of every distinct key, including
descending keys and keys at either signed limit.

- The parent failed both targeted cases. The corrected build passed
  236 focused tests. Checks cover exact capacity, a one-byte shortage,
  duplicate offsets, explicit cancellation, existence joins and credit
  return. An independent cache owner stayed live when the smaller
  directory fit. The pool could still reclaim it when neither fit.
- On a separate 64 MiB fixture, all 288 ordered joins had identical
  answers, build key counts, ordered rows and directory bytes. The
  fixture used ascending and descending order, duplicates, NULLs,
  six key spacings, earlier selections, inner and left joins, all
  four inputs and one or four workers. Peak native reservations
  were 9,593,892 bytes on both builds.
- The independent three-table fixture preserved all 192 answers,
  match counts, aggregate rows and validated cell counts. The
  six-table fixture retained the same 1,291,080 directory bytes and
  indexed 1,272,750 keys on each input.
- All 49 validation stages passed. The workspace passed 3,453
  tests across all targets. The native profile passed 1,967 tests
  with six ignored. The CLI profile passed 66. The 75 public checks
  covered all five surfaces. CPU studies remained paused.

| Maximum native reservation, bytes | Parent at 256 MiB | Fix at 256 MiB | Parent at 2 GiB | Fix at 2 GiB |
| --- | ---: | ---: | ---: | ---: |
| Parquet | 58,885,485 | 58,930,733 | 373,356,171 | 373,442,755 |
| Direct Vortex | 16,499,861 | 16,499,797 | 206,169,682 | 206,172,698 |
| ORC | 34,209,742 | 34,218,601 | 348,802,783 | 348,797,859 |
| Arrow IPC | 31,010,203 | 31,837,560 | 339,821,324 | 339,853,508 |

These are observed pool reservations. Keep process RSS separate.
The largest increase was 827,357 bytes on restricted Arrow IPC.

| Query subset across four inputs | Calls | Prior engine, ms | Trial engine, ms |
| --- | ---: | ---: | ---: |
| Filtered keys in a long join chain | 4 | 645.950 | 660.917 |
| Other joins with ordered keys | 20 | 2,151.687 | 2,173.282 |
| Two grouped star joins | 8 | 631.831 | 635.223 |
| Chained date and decimal grouping | 4 | 440.874 | 445.799 |
| Additional grouped join chains | 16 | 1,889.465 | 1,911.115 |
| Date range after row comparisons | 4 | 423.223 | 425.898 |
| Two fanout joins | 8 | 500.388 | 502.515 |
| Other grouped dimension joins | 8 | 411.253 | 411.034 |
| Mixed range and membership joins | 4 | 445.198 | 452.402 |
| Other multi-input reductions | 32 | 3,552.694 | 3,594.129 |
| Paired text alternatives | 4 | 363.893 | 365.546 |
| Other grouped join chains | 12 | 1,525.572 | 1,545.569 |
| Wide integer Top-K | 12 | 928.825 | 926.621 |
| Joins | 96 | 4,152.080 | 4,176.448 |
| TPC-H | 88 | 7,589.158 | 7,661.828 |
| Grouping | 100 | 3,590.052 | 3,616.260 |
| Top-K | 36 | 2,003.595 | 2,002.215 |
| Lookups | 36 | 1,086.569 | 1,092.540 |
| Wide scans | 16 | 444.388 | 437.751 |
| Filters | 40 | 635.813 | 639.140 |
| Distinct | 20 | 246.633 | 247.658 |
| Sets | 8 | 183.887 | 183.744 |
| Windows | 4 | 82.975 | 83.561 |
| All queries | 444 | 20,015.149 | 20,141.145 |

Subsets overlap. Direct Vortex accounted for 115.785 ms of the
increase, including 88.133 ms across its 22 TPC-H statements. Arrow
IPC saved 29.057 ms. One pass cannot identify the cause of these
movements or establish a repeatable loss. The new grant boundary
is covered by separate tests.
