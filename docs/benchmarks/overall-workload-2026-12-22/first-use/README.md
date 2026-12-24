# Shared declaration and Arrow export

[Local timing tables](timings.md) · [Per-query clocks](cases.csv) ·
[Build, sessions and decision](environment.json) ·
[Parent](../ordered-ranges/README.md) ·
[Replay procedure](../../../../benchmarks/traditional_analytics/query_surface/overall_workload/README.md)

**Retain** `b3ed17b137cb1e70daf87f9f595237077a915006`. SQL through Arrow fell by
1.249678 s (4.22%) over the same 111 verified Parquet requests. Both native
binaries were byte-identical to the parent. Engine time alone fell by 1.228036 s.
This single observation supports the workflow decision. It cannot establish
that Python changes accelerated the native engine.

| ShardLoom time in seconds | Parent | Current |
| --- | ---: | ---: |
| All 111, SQL through Arrow | 29.631835 | 28.382157 |
| All 111 with six session setups | 29.837757 | 28.588340 |
| All 111 inside the engine | 29.201634 | 27.973598 |
| All 111 outside the engine, excluding setup | 0.430201 | 0.408559 |
| Comparable 110, SQL through Arrow | 29.597403 | 28.347048 |
| Common 109, SQL through Arrow | 27.008509 | 25.969475 |
| Original 89, SQL through Arrow | 9.739660 | 9.267103 |
| TPC-H 22, SQL through Arrow | 20.223385 | 19.421825 |

The same six processes, 17 inputs, exact SQL, answer checks, worker grants,
memory ceilings and deadlines apply. Each query ran once without warmup or
a retry. The 111 include the independently verified truncating cast. Exclude
it and the DataFusion Q01 disagreement from four-engine comparisons. All
rival observations came from the original receipts.

## First and later calls

Take the first case of each (profile, memory grant) session in file order.
Keep the same 110 comparable statements as the parent for this split. The
other 104 are different queries in the same sessions, not warmed replays.

| Milliseconds, summed | Parent | Current | Change |
| --- | ---: | ---: | ---: |
| Package import, six sessions | 15.266 | 18.643 | +3.377 |
| Context construction | 190.277 | 186.579 | -3.698 |
| Source registration | 0.378 | 0.961 | +0.583 |
| Combined setup | 205.922 | 206.182 | +0.261 |
| SQL, first six | 32.728 | 33.362 | +0.634 |
| SQL, later 104 | 17.790 | 17.084 | -0.706 |
| Other collection, first six | 9.018 | 9.896 | +0.877 |
| Other collection, later 104 | 75.670 | 72.786 | -2.884 |
| Arrow, first six | 283.353 | 266.370 | -16.982 |
| Arrow, later 104 | 10.770 | 8.223 | -2.548 |

The combined setup observation was essentially unchanged. First declarations
and first collection overhead rose. The clearest boundary change was the
19.530 ms drop in Arrow export across these 110 cases. First export still
dominates that clock. Moving a dependency import into setup would change
the attribution without eliminating the cost.

## What changed

The context resolves 59 optional service and discovery methods when requested.
SQL and DataFrame declarations retain one native plan per owner. Ordinary
operations no longer copy source names into a Python set or request the
input-index list when no child has an additional resource ceiling. The
native binder remains authoritative for named relations, aliases and CTEs.

Completed results and streamed batches share the same Arrow consumer. An
exact native owner with plain leaf fields uses its validated stream schema.
Nested, extension, metadata-bearing and foreign streams still take the
schema-aware path. Typed report values and temporal codecs load on demand.
No public result, prepared input or execution state is cached globally.

The installed wheel passed cross-surface, post-close ownership, decimal and
schema checks. The parent and candidate agreed on 4,663 Python API entries,
including arguments and resolved annotations. Independent tests cover
noncanonical metadata, fixed and variable tensors, repeated exports, empty
results, omitted limits, shadowed relations and non-native producers.

## Diagnostic on the parent

[Exclusive stages](diagnostic-stages.csv) · [Module and class owners](diagnostic-imports.csv)

One separate unscored pass on an instrumented copy of the ordered-range
parent selected the six largest verified TPC-H engine observations and the
largest from each of the other nine families. All 15 answers verified.
Five fresh sessions gave five first and ten later calls. The phase clocks
include instrumentation overhead. Within a phase, nested main-thread import
and dataclass intervals are assigned to the innermost owner. Each phase
sums exactly. The remaining time includes ordinary execution.

| Stage | Total ms | Main contributors, ms |
| --- | ---: | --- |
| Context | 162.614 | ShardLoom modules 124.418, dataclasses 21.344, other imports 16.345 |
| First SQL | 26.703 | ShardLoom modules 12.805, native extension 10.496, dataclasses 1.314 |
| Later SQL | 2.300 | No further measured import or class work |
| First Arrow | 259.862 | PyArrow 116.125, NumPy 89.566, other dependencies 47.182, ShardLoom 5.887 |
| Later Arrow | 1.330 | No further measured import or class work |

The native spans are **inclusive** within caller clocks. First calls
recorded 2.786 ms in controller acquisition, including 2.757 ms in pool
creation, and 0.033 ms in session creation. Native SQL binding measured
1.103 ms on first calls and 1.630 ms on later calls. Report assembly took
0.661 and 0.842 ms respectively. Do not add these spans to the table.
The dependency-heavy first Arrow call keeps its real PyArrow table contract.
No extra timers entered either release build.
