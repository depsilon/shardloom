# Shared relational fixes on the 111-case Parquet replay

[All clocks and categories](timings.md) · [Per-query evidence](cases.csv) ·
[Build and decision](environment.json) · [Original observations](../README.md)

Revision `678e8b0b39799c6342394d441c2585de6a43599b` returned **111 of 111** results
within the existing limits. All 22 TPC-H queries matched the independent
reference. The pass corrected 15 errors and six deadline failures. No
reference answer, SQL statement, input file, deadline or grant changed.
The runner verified the wheel's library and CLI, ran each statement once
without warmups or retries, and reused the three original rival receipts.

## Population and decision

| ShardLoom population | Cases | SQL through Arrow, s | Engine, s |
| --- | ---: | ---: | ---: |
| Original verified cases on the parent | 89 | 9.008863 | 8.649139 |
| Same cases on the corrected build | 89 | 9.079205 | 8.753006 |
| Restored cases on the corrected build | 21 | 21.304292 | 21.225178 |
| All comparable ShardLoom results | 110 | 30.383498 | 29.978184 |
| Common to all four engines | 109 | 27.916285 | 27.565712 |

The performance decision is **drop**. The inherited workflow increased
by 70,342,584 ns (0.78%) on this pass. A single observation cannot separate
run variation from a code effect. The correctness repairs are required for
the restored requests. The performance reference for the 89 stays at
9.008863 s. The 110-case total is a control for coverage and measurement of
the repaired operators. Report both populations until a faster build also
passes the inherited gate. Never credit a new answer as a timing gain.

Six session setups total 0.204122 s. With setup the corrected build took
30.587619 s on the 110 and 28.120407 s on the common 109. The 111 returned
calls sum to 30.417444 s before setup, including 0.0339465 s for the
semantically different cast. Session setup is added only once per session.

Two exclusions explain the different denominators.

- `monthly_like` truncates on ShardLoom, Polars and DataFusion. DuckDB rounds
  to nearest even. An integer quotient and remainder check on the five
  million input rows found 164,384 exact halves. Rounding moves 2,383,558 records
  to another bucket. All 13 grouped sums match each engine's rule.
- Q01 passes on ShardLoom, Polars and DuckDB. The saved DataFusion answer
  misses the fractional tolerance. Q01 remains in the ShardLoom total.

## Work exposed by the corrected pass

On the common 109, the 21 TPC-H cases account for 72.7% of the summed gap
to the fastest eligible rival per request. Polars has no equivalent memory
cap and is excluded from the eight constrained minima. Raw four-engine
times remain in the table. These local comparisons are unaudited.

| Query | SQL through Arrow, s | Shared work to inspect |
| --- | ---: | --- |
| Q21 | 3.826 | Keyed semi and anti joins with a residual, repeated source demand |
| Q17 | 3.062 | Grouped correlation, early key filtering and repeated decimal input |
| Q13 | 2.978 | Build-side conditions on a left join, wildcard matching, counts |
| Q01 | 2.467 | Decimal projection reuse, grouped sums and averages |
| Q07 | 1.623 | Join order, source pruning and cross-input disjunctions |

Q21 peaked at 1,503,752,120 bytes of reported native reservation against a
2 GiB grant. This metric is separate from process memory. The clock table
uses the existing SQL-to-Arrow boundary. No competitor exposes ShardLoom's
internal engine clock.

## Reproduction

Use the [replay procedure](../../../../benchmarks/traditional_analytics/query_surface/overall_workload/README.md)
with the revision and binary hashes in the environment file. For report
reconstruction select `--shardloom shardloom-relational --parent shardloom-base`.
The portable tests rebuild the decision and clock totals from the CSV and
compare every saved rival column to the original.
