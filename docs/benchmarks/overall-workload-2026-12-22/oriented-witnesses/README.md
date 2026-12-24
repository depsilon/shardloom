# Bound existence joins

[Timings by input and family](timings.md) · [Per-case observations](cases.csv) ·
[Build and decision](environment.json) ·
[Replay procedure](../../../../benchmarks/traditional_analytics/query_surface/overall_workload/README.md)

**Retain `6aea8a9a60871313294765799c8c8a5ea5922178`.** Against the
[previous retained build](../held-owners/README.md), the complete Parquet
SQL-through-Arrow time went from 18.993151 s to 17.942030 s, a 5.53% reduction.
Session setup is separate. Only the 109 common answers enter the saved local
competitor comparison. The supplied Linux results stay separate.

Each input ran once on the same build, with the original memory, worker
and five-second limits. All four completed 110 standard comparisons plus
the independently checked 13 buckets of `monthly_like`. The different
integer cast rules remain visible. No timeout or failed query was replaced.
The [interrupted observation](../predicate-domains/README.md) is independent.

The bound planner can put the smaller side in the index when the count,
sort and existence conditions prove that probe order is immaterial. It
keeps the output origins and every duplicate. Signed existence keys reuse
the integer read for the equality hash. Fully consumed internal signed
batches no longer need a detached build copy. The planner never sees case
identifiers, fixture sizes or SQL text.

The integration includes the connected-product planner, compressed-text
metadata reuse and exact-predicate checks. It excludes the rejected sparse
integer cache. The single pass measures that combination. On Parquet,
TPC-H 21 fell from 2.673320 s to 1.235050 s through Arrow, more than the
net gain across all requests. TPC-H 7 rose by 0.111085 s. On direct Vortex,
TPC-H 21 used 0.9888 s in the engine. TPC-H 18 still spent 1.639 s more
than Parquet. ORC's two widest Top-K requests together spent 1.078 s more
than Parquet. These gaps prioritize the next experiments.
