# CPU use across the full workflow, December 26

**Automatic execution finished sooner but used substantially more CPU.**
On the [retained join build](../shared-chain-reductions/README.md),
the complete Parquet workload took 18.7% less time from SQL through Arrow
with ten available lanes than with four. It used 48.1% more CPU time.
Of the 22 calls that took longer and used more CPU, 19 were outside
TPC-H. The four-lane setting reached 90% of its requested lanes on
45 of 111 SQL-to-Arrow calls. The automatic setting reached it on none.

Use elapsed time and CPU together. The four wide direct Vortex scans
took around 4 to 6 ms each in collection with automatic workers, using
about one core. In contrast, returning 32 payload columns for a bounded
sort took 476 ms and averaged 1.18 cores. An extra task for an inexpensive
metadata answer can add cost. A long single-consumer scan deserves a
closer look.

## Where to change the shared engine

- **Split the ordering work.** Eight of nine Top-K requests on every input
  reported one operator worker in both configurations. Some had ten source
  workers. A worker-local prefix must validate losing rows and hold only
  bounded data before a stable merge. The grouped case already used several
  workers. Keep the same physical operator for expressions and public APIs.
- **Reduce repeated state.** Grouping and distinct account for ten of the
  22 Parquet slowdowns. In four mixed text and integer grouping calls,
  moving from four to ten roughly doubled CPU cost without shortening
  collection. Test disjoint state ownership and ordered merge work before
  increasing fanout.
- **Carry the grant across boundaries.** Check configured, admitted and
  actual worker counts separately. A session ceiling, source granularity,
  in-flight memory, ordered publication and the caller's lane can each
  limit runnable work. Test explicit limits below and above prior requests
  in the same session. Preserve cancellation and resource ownership.
- **Keep the engine responsible for scheduling.** PulseWeave's
  [existing policy report](../../../architecture/pulseweave-runtime-control.md)
  supplies no proof that a SQL task ran. Use the shared runtime to apply
  changes. Check actual work, retained bytes and completed ranges. A higher
  grant alone does not establish an improvement.

## Four engines on the same 101 Parquet requests

The table includes queries with the same answer in both settings. It excludes the eight constrained calls, the cast difference and the precision mismatch. Each row uses the same SQL-through-Arrow boundary. CPU is process time summed across threads.

| Engine | Workers | SQL, s | Collect, s | Export, s | Execution to Arrow, s | Total, s | CPU, s | Cores |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| ShardLoom | four | 0.036 | 6.558 | 0.185 | 6.742 | 6.778 | 18.622 | 2.75 |
| ShardLoom | auto | 0.035 | 5.316 | 0.181 | 5.497 | 5.531 | 27.420 | 4.96 |
| Polars | four | 0.014 | 2.263 | 0.175 | 2.439 | 2.453 | 8.977 | 3.66 |
| Polars | auto | 0.011 | 1.641 | 0.181 | 1.822 | 1.833 | 12.698 | 6.93 |
| DuckDB | four | 0.076 | Combined | Combined | 2.949 | 3.026 | 10.557 | 3.49 |
| DuckDB | auto | 0.075 | Combined | Combined | 2.205 | 2.280 | 14.555 | 6.38 |
| DataFusion | four | 0.030 | Combined | Combined | 2.686 | 2.716 | 9.804 | 3.61 |
| DataFusion | auto | 0.028 | Combined | Combined | 2.080 | 2.108 | 14.425 | 6.84 |

DuckDB and DataFusion return Arrow in the execution call. Execution to Arrow includes collection and export where those clocks are separate. SQL plus execution to Arrow gives the total. Imports, registration and context creation belong to sessions, so this filtered comparison leaves them out.

## ShardLoom on all 111 requests per input

| Input | Workers | Setup, s | SQL, s | Engine, s | Other collect, s | Collect, s | Export, s | SQL to Arrow, s | With setup, s |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Parquet | four | 0.177 | 0.046 | 7.332 | 0.086 | 7.418 | 0.280 | 7.744 | 7.922 |
| Parquet | auto | 0.181 | 0.046 | 5.891 | 0.082 | 5.973 | 0.273 | 6.292 | 6.473 |
| Direct Vortex | four | 0.178 | 0.046 | 12.242 | 0.197 | 12.439 | 0.278 | 12.762 | 12.940 |
| Direct Vortex | auto | 0.181 | 0.047 | 9.908 | 0.198 | 10.106 | 0.289 | 10.441 | 10.622 |
| ORC | four | 0.179 | 0.044 | 11.169 | 0.072 | 11.241 | 0.283 | 11.568 | 11.747 |
| ORC | auto | 0.178 | 0.045 | 9.456 | 0.072 | 9.528 | 0.280 | 9.853 | 10.031 |
| Arrow IPC | four | 0.180 | 0.045 | 6.963 | 0.066 | 7.030 | 0.293 | 7.367 | 7.547 |
| Arrow IPC | auto | 0.179 | 0.046 | 5.771 | 0.067 | 5.838 | 0.294 | 6.178 | 6.357 |

| Input | Workers | SQL to Arrow CPU, s | Cores | Share of lanes | CPU with setup, s | Cores with setup | Calls reporting one operator worker |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Parquet | four | 21.689 | 2.80 | 70.0% | 21.867 | 2.76 | 29 |
| Parquet | auto | 32.116 | 5.10 | 51.0% | 32.296 | 4.99 | 29 |
| Direct Vortex | four | 38.065 | 2.98 | 74.6% | 38.243 | 2.96 | 34 |
| Direct Vortex | auto | 54.189 | 5.19 | 51.9% | 54.370 | 5.12 | 34 |
| ORC | four | 26.810 | 2.32 | 57.9% | 26.988 | 2.30 | 29 |
| ORC | auto | 33.395 | 3.39 | 33.9% | 33.573 | 3.35 | 29 |
| Arrow IPC | four | 19.786 | 2.69 | 67.1% | 19.965 | 2.65 | 23 |
| Arrow IPC | auto | 28.950 | 4.69 | 46.9% | 29.129 | 4.58 | 23 |

Engine and other collection time are parts of collect. Setup sums six sessions. The last column in the second table describes the reported operator grant. Readers and upstream work can use CPU concurrently. Physical reads, finalization and validation also consume time within a query.

## Full Parquet workload by family

| Family | Calls | Four, s | CPU, s | Cores | Auto, s | CPU, s | Cores | Slower with higher CPU |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| All 111 | 111 | 7.744 | 21.689 | 2.80 | 6.292 | 32.116 | 5.10 | 22 |
| Outside TPC-H | 89 | 4.644 | 14.202 | 3.06 | 3.680 | 21.288 | 5.79 | 19 |
| Distinct | 5 | 0.175 | 0.568 | 3.24 | 0.160 | 0.870 | 5.44 | 2 |
| Filters | 10 | 0.144 | 0.533 | 3.71 | 0.110 | 0.803 | 7.32 | 1 |
| Grouping | 25 | 1.266 | 4.070 | 3.21 | 1.148 | 6.965 | 6.07 | 8 |
| Joins | 24 | 1.361 | 5.059 | 3.72 | 0.943 | 7.270 | 7.71 | 0 |
| Lookups | 9 | 0.262 | 0.382 | 1.46 | 0.217 | 0.492 | 2.27 | 3 |
| Sets | 2 | 0.149 | 0.193 | 1.30 | 0.133 | 0.213 | 1.60 | 0 |
| TPC-H | 22 | 3.100 | 7.488 | 2.42 | 2.613 | 10.827 | 4.14 | 3 |
| Top-K | 9 | 0.576 | 0.890 | 1.55 | 0.483 | 1.147 | 2.37 | 4 |
| Wide scans | 4 | 0.671 | 2.468 | 3.68 | 0.447 | 3.489 | 7.81 | 0 |
| Windows | 1 | 0.040 | 0.040 | 1.00 | 0.040 | 0.040 | 1.00 | 1 |

The two top rows are summaries. The remaining rows classify complete queries. A TPC-H join stays under TPC-H. This is a comparison of the two settings on one build. It does not measure a code change.

## Setup and first use

| Engine | Workers | Import, s | Context, s | Register, s | Setup, s | Setup CPU, s | First six queries, s | First exports, s |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| ShardLoom | four | 0.0147 | 0.1624 | 0.0003 | 0.1774 | 0.1773 | 0.775 | 0.271 |
| ShardLoom | auto | 0.0144 | 0.1660 | 0.0004 | 0.1808 | 0.1804 | 0.601 | 0.265 |
| Polars | four | 0.3723 | 0.0006 | 0.0013 | 0.3742 | 0.3518 | 0.386 | 0.251 |
| Polars | auto | 0.3372 | 0.0010 | 0.0011 | 0.3393 | 0.3460 | 0.344 | 0.249 |
| DuckDB | four | 0.2100 | 0.0571 | 0.0109 | 0.2781 | 0.2779 | 0.398 | Combined |
| DuckDB | auto | 0.2070 | 0.0522 | 0.0096 | 0.2688 | 0.2710 | 0.392 | Combined |
| DataFusion | four | 0.4092 | 0.0043 | 0.0078 | 0.4213 | 0.4125 | 0.157 | Combined |
| DataFusion | auto | 0.4014 | 0.0022 | 0.0064 | 0.4100 | 0.4039 | 0.112 | Combined |

First calls are the first request of each profile and budget session in the original order. They include the cost of the actual queries. A first-call difference cannot be attributed entirely to initialization. The session clocks include the constrained session on each engine.

## Separate trace of 18 cases

The [focused diagnostic](collection.csv) compares the
[shared materialized sources](../materialized-source-ownership/README.md)
and [shared join chains](../shared-chain-reductions/README.md) revisions.
It used the same 18 requests with a 2 GiB budget per call on both builds.
All 72 results matched. Native worker and stage timers were enabled only
in these local builds. Do not combine the trace with the full-run clocks.

| Build | Setting | Engine, s | Collect, s | Collect CPU, s | Cores during collect | SQL to Arrow, s | Cores through Arrow |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Before | Four | 2.783 | 2.800 | 8.011 | 2.86 | 3.014 | 2.73 |
| After | Four | 2.465 | 2.482 | 8.624 | 3.47 | 2.706 | 3.27 |
| Before | Auto | 2.121 | 2.138 | 11.177 | 5.23 | 2.356 | 4.83 |
| After | Auto | 1.721 | 1.739 | 12.432 | 7.15 | 1.965 | 6.44 |

With four lanes, Q09 moved from 1.66 to 3.24 cores during collection,
Q14 from 1.34 to 3.75, Q18 from 1.18 to 2.05 and Q21 from 1.25 to
3.19. The other 11 non-TPC-H cases taken together stayed at 3.50 cores.
Their collection time increased by 1.5% with four lanes and 5.9% on
automatic. The sample overstates parallelism relative to the full run.

## Scope and reproduction

These are separate, unscored diagnostics. The [scored workload](../README.md)
keeps its original clocks, four-worker policy, saved competitor observations
and 111-call Parquet decision. No CSV, TSV or Avro inputs were read.

- The [identity record](identity.json) pins the harness, hardware, packages,
  manifests and build. The Apple M5 host exposed ten logical cores with
  no affinity setting. ShardLoom 1.4.0 used revision `9b401c4b6`.
  Each policy ran once, four first, then automatic, with fresh workers per
  profile and memory budget, no warmup and no cache manipulation. The
  supervisor checked storage and competing work. A single pass cannot
  control for cache order, differing core speeds or all host activity.
- All 1,554 calls returned. All 888 ShardLoom answers matched the reference.
  DuckDB returned a verified nearest-even cast in `monthly_like`, while the
  other three returned the verified truncation. DataFusion returned a
  different precision in Q01. These two cases are outside the shared
  comparison. Polars has no equivalent memory cap here. Exclude the eight
  256 MiB requests from the four-engine table. The 2 GiB policy for the
  other calls is a workload setting. The engines do not account for
  memory identically.
- The [request clocks](requests.csv) and [session clocks](sessions.csv)
  use nanoseconds. Divide summed process CPU by summed elapsed time over
  exactly the same boundaries. Process CPU includes all process threads.
  Caller time overlaps process time. Neither measures the fraction spent
  doing useful work. The worker count or partition setting cannot enforce
  host affinity. Do not add nested clocks, divide by the native engine
  clock, or average per-query ratios.
- Use the [diagnostic harness](../../../../benchmarks/traditional_analytics/query_surface/overall_workload/cpu/README.md)
  to verify and export the receipts. Input preparation, Python result
  conversion for the answer check, child process startup, interprocess
  transfer and the supervisor are outside the public clocks. The session
  clock starts just before importing the measured package.
