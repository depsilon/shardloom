# Ordered join ranges and decimal selections

[Full timing table](timings.md) · [Per-query clocks](cases.csv) ·
[Receipts and decision](environment.json) · [Procedure](../../../../benchmarks/traditional_analytics/query_surface/overall_workload/README.md)

**Retain** revision `427d9dcc6c8f83e72d906eeb1e42dd55f7e4c349`.
All 111 Parquet requests ran once on one release build. Every returned
result was verified, including all 22 TPC-H answers and the 13 truncating
integer-cast buckets. The same archived inputs, SQL, four workers, grants,
deadlines and local competitor receipts were used. No external engine was
invoked to execute a ShardLoom request.

| ShardLoom population | Cases | Reference SQL through Arrow, s | Current SQL through Arrow, s | Current engine, s |
| --- | ---: | ---: | ---: | ---: |
| Complete local decision | 111 | 30.417444 | 29.631835 | 29.201634 |
| Comparable ShardLoom answers | 110 | 30.383498 | 29.597403 | 29.168073 |
| Common to all four engines | 109 | 27.916285 | 27.008509 | 26.637650 |
| Original verified population | 89 | 9.008863 | 9.739660 | 9.396120 |
| TPC-H | 22 | 21.646500 | 20.223385 | 20.136440 |

## Decision and limits

The December 22 maintainer decision uses the sum of all 111 verified
ShardLoom workflows. This pass reduced that sum by 785,608,797 ns (2.58%)
against the [first complete run](../relational/README.md) and by 932,033,298 ns
against the [ordered join attempt](../join-demand/README.md). Including
six setups, the reference took 30.621566 s and this build took 29.837757 s.
One observation per statement cannot separate the effects of individual
changes, cache state or host variation.

The raw comparison without the cast improved by 786,094,797 ns. The
[original 89](../README.md) increased by 730,797,122 ns (8.11%). Keep
both diagnostics and previous decisions intact. The original 89 no
longer veto the complete-workflow decision. Prior to this clarification,
the report evaluated 110 and excluded `monthly_like`. The updated report
reuses the same receipts and stores that verdict under `comparable_110`.

For `monthly_like`, the reference took 33,946,500 ns and the candidate
34,432,500 ns. Each ShardLoom answer exactly matches the truncating
reference for 5,000,000 rows. DuckDB uses nearest-even rounding, so this
case stays out of the cross-engine table. Q01 remains excluded from that
table because the saved DataFusion answer is outside the frozen tolerance.
The cast's component clocks are recorded in the decision receipt.
The other 110 component clocks are in the per-query file.

## What to inspect next

The first calls of the six sessions account for 283.353 of 294.123 ms of
Arrow export and 32.728 of 50.518 ms of SQL declaration on the 110. Context
creation accounts for 190.277 of 205.922 ms of setup. Check fresh and reused
contexts separately. Initialization deferred into the first action must
still be counted in the end-to-end check.

Q21 took 3.448 s and Q10 took 3.225 s. Q10 remains slower than the original
0.439 s result before the encounter-order correction. The aggregate win
does not establish a Q10 improvement. Measure where joins spend time before
changing the existing ordering, validation or memory contracts.
