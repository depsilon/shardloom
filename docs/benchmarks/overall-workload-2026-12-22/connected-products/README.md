# Keyed joins without row counts

[Complete clocks](timings.md) · [Per-case observations](cases.csv) ·
[Identities and decision](environment.json) ·
[Replay procedure](../../../../benchmarks/traditional_analytics/query_surface/overall_workload/README.md)

All four inputs returned all 111 expected answers on
`092b92c5d061a78ec1ebcd990fd83083d39331aa`. Each used the same installed
wheel, statements, session boundaries, four workers, memory budgets and
five-second deadline. Each had one pass. File conversion and readback
are separate. The saved competitor comparison still covers 109 answers.

**Drop as a speed trial.** Parquet SQL through Arrow rose from 18.993151 s
to 19.250940 s. Keep [the held-input build](../held-owners/README.md) as
the performance reference. Carry the coverage fix into the next shared
trial and judge that integration against the same retained parent.

## What IPC uncovered

The planner knew about mandatory equality predicates between nonadjacent
inputs. It also required row counts before nesting keyed subtrees. When
counts were absent, a Cartesian prefix could consume the query budget.
The original [three timeouts](../columnar-inputs/README.md) remain in the
record. TPC-H 2, 8 and 9 now pass with their original limits. The fix
also passed two independent fixtures of different sizes.

The planner can nest adjacent intervals of owned scans without an estimate.
Where the result permits changing input order, it ranks connected inputs by
row counts when available for all, otherwise by held byte sizes when available
for all. It never compares bytes against rows. Output positions, residual
predicates, external producers and order-sensitive plans retain their contracts.

## Remaining work

Direct Vortex spent 9.612122 s more in the engine than Parquet. TPC-H 13,
21 and 18 accounted for 5.545797 s of that difference (57.7%). Investigate
candidate text selection, packed probes and decimal access in the shared
operators. The clocks do not isolate the cost of any one encoding.
