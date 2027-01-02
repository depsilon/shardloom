# G248 · Series 5E timing observation

**Informational only.** The January 2 authorization covered one isolated
pass after [installed join verification](../../evidence/shared-computation-2027-01-01/joins.md)
and before Series 5F. [G223](../shared-sealed-dimension-matches/README.md)
remains the accepted performance reference and
[G246](../shared-representation-parity/README.md) the architectural
comparison. [G247](../shared-arithmetic-consumers/README.md) and G248
carry no performance verdict. Further timing and profiling remain paused.

[444 paired calls](pairs.csv) · [Cases](cases.csv) ·
[Environment](environment.json) · [Resources](paired_resources.json) ·
[Family totals](families.csv) · [Timing evidence](timings.md) ·
[Paired breakdown](comparison.md)

## Engine time in seconds

Each input ran the same 111 queries once. The last three columns compare
G248 with each earlier observation for that input. All four complete
workflows include the first call in every session.

| Input | G223 | G246 | G247 | G248 | vs G223 | vs G246 | vs G247 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Parquet | 3.943040 | 4.009173 | 4.388449 | 4.313643 | +9.40% | +7.59% | -1.70% |
| Direct Vortex | 6.920638 | 7.138567 | 7.402211 | 7.092588 | +2.48% | -0.64% | -4.18% |
| ORC | 5.356318 | 5.198552 | 5.379275 | 5.408897 | +0.98% | +4.05% | +0.55% |
| Arrow IPC | 3.400636 | 3.818493 | 6.915969 | 6.964579 | +104.80% | +82.39% | +0.70% |

The 22 TPC-H cases below are a subset of those same calls.

| Input | G223 | G246 | G247 | G248 | vs G223 | vs G246 | vs G247 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Parquet | 1.506967 | 1.560621 | 1.674471 | 1.663412 | +10.38% | +6.59% | -0.66% |
| Direct Vortex | 2.712978 | 2.789295 | 2.951754 | 2.735818 | +0.84% | -1.92% | -7.32% |
| ORC | 1.978900 | 1.994380 | 2.015965 | 2.068203 | +4.51% | +3.70% | +2.59% |
| Arrow IPC | 1.221334 | 1.321155 | 1.934312 | 1.955231 | +60.09% | +47.99% | +1.08% |

## Reading the differences

Against G247, 89 Parquet and 93 direct Vortex calls took less engine
time. The other 22 and 18 calls took more. On ORC 65 calls took less and
46 took more. On IPC the split was 51 and 60. The largest Vortex
decreases were Q19 (75.550 ms) and Q05 (46.764 ms). Q09 used 21.836 ms
less on Vortex but added 18.336 ms on Parquet, 27.775 ms on ORC and
23.121 ms on IPC. All four independently demonstrated direct Q09
aggregation. That activation alone cannot predict end-to-end performance.

IPC was the fastest input in G223. Every IPC call in G248 took more engine
time than its G223 counterpart. Of the additional 3.564 seconds, the
22 TPC-H calls accounted for 0.734 seconds. Lookups, Top-K and wide scans
accounted for another 1.652 seconds combined. The gap was already visible
in G247. Check common preparation, scheduling, ownership and delivery
across simple and complex calls in the [shared execution queue](../../../architecture/phased-execution-plan.md#series-5--universal-execution-efficiency).

These are whole-query observations. They cannot separate the effects of
the join changes from other changes since each reference or establish
variation between runs. The separate [operator controls](../../evidence/shared-computation-2027-01-01/joins.md#where-work-moved)
identify which computations changed and which costs remain.

## Verification and replay

The [frozen procedure](../../../../benchmarks/traditional_analytics/query_surface/overall_workload/README.md)
used the ordinary installed wheel and CLI at
`60506b4a89a274f57418954c63d6e3a20807af2f`. The run kept the original statement order,
six sessions per input, four workers, 256 MiB or 2 GiB grants and the
five-second limit per call. No warmups, retries, new rival runs or profiling.
Each receipt passed supervision. The input generations, statement
identities, types and ordered answers matched all three references.
Each input had 110 ordinary matches plus all 13 verified buckets of the
`monthly_like` truncating cast. The 109 common competitor answers
exclude that cast and Q01.

Use the four sealed worker folders with `report.py --observation`.
The [offline comparison](../compare_trials.py) pairs G248 with G223.
The same comparison against G246 and G247 checks ordering, input
identity, answers and resource grants. These checks require no further
query execution. All 14 measurement program digests matched G247.
For audit, the geometric means of the four complete G248/G223 input
ratios are **1.233992** for engine time and
**1.241250** for SQL through Arrow. The existing
acceptance procedure remains unchanged.

`fallback_attempted=false`, `external_engine_invoked=false`,
`claim_gate_status=not_claim_grade`.
