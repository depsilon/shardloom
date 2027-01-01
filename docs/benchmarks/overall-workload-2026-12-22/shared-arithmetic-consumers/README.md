# G247 · Series 5C timing observation

**Informational only.** This observation accompanies the
[arithmetic verification](../../evidence/shared-computation-2027-01-01/arithmetic.md).
It makes no performance or kernel eligibility decision.
[G223](../shared-sealed-dimension-matches/README.md) remains the accepted
performance reference and [G246](../shared-representation-parity/README.md)
the architectural comparison. Further timing and profiling remain paused.

[All 444 paired calls](pairs.csv) · [Cases](cases.csv) ·
[Environment](environment.json) · [Resources](paired_resources.json) ·
[Family totals](families.csv) · [Timing evidence](timings.md) ·
[Paired breakdown](comparison.md)

## Engine time in seconds

One execution of each of the same 111 queries per input. The last two
columns compare the observed engine total with each earlier total.

| Input | G223 | G246 | G247 | vs G223 | vs G246 |
| --- | ---: | ---: | ---: | ---: | ---: |
| Parquet | 3.943040 | 4.009173 | 4.388449 | +11.30% | +9.46% |
| Direct Vortex | 6.920638 | 7.138567 | 7.402211 | +6.96% | +3.69% |
| ORC | 5.356318 | 5.198552 | 5.379275 | +0.43% | +3.48% |
| Arrow IPC | 3.400636 | 3.818493 | 6.915969 | +103.37% | +81.12% |

The 22 TPC-H statements are part of those same 111 calls.

| Input | G223 | G246 | G247 | vs G223 | vs G246 |
| --- | ---: | ---: | ---: | ---: | ---: |
| Parquet | 1.506967 | 1.560621 | 1.674471 | +11.12% | +7.30% |
| Direct Vortex | 2.712978 | 2.789295 | 2.951754 | +8.80% | +5.82% |
| ORC | 1.978900 | 1.994380 | 2.015965 | +1.87% | +1.08% |
| Arrow IPC | 1.221334 | 1.321155 | 1.934312 | +58.38% | +46.41% |

## Reading the differences

Compared with G246, IPC engine time increased on 106 calls and decreased
on five. All six session totals increased. The 12 wide requests accounted
for 1.085 s of the 3.097 s increase. The five largest increases were
`lookup_32`, `top_32`, `lookup_16`, `scan_32` and `top_16` in that session.
The 22 TPC-H calls together accounted for 0.613 s. These classifications
describe whole calls. They cannot identify a responsible change, isolate
5C from the rest of Series 5 or estimate variation between runs. Use the
separate installed controls to evaluate the arithmetic mechanisms.

## Verification and replay

The [frozen procedure](../../../../benchmarks/traditional_analytics/query_surface/overall_workload/README.md)
used the installed ordinary wheel and CLI at
`68f0fb9c1dfee6bc41cffe34a10fcd19f1815136`. Each format ran in isolation with the original
statement order, six sessions, four workers, 256 MiB or 2 GiB grants and
a five-second per-call limit. No warmups, retries, new rival runs or
profiling. All supervision checks passed. The same inputs, generations,
types and complete answers were reconciled against both references.
Each input has 110 ordinary matches plus all 13 independently verified
`monthly_like` cast buckets. The 109 shared competitor answers exclude
that cast and Q01.

The first offline report failed closed on a changed program digest.
Compared with G246, the sole change to the sealed programs was the addition
of 83 lines to `query_surface/evidence.py` for diagnostic schemas and
`validate_computation`. Removing the insertion reconstructs the historical
file byte for byte. Neither worker imports it during execution. The input
identity and post-clock validation functions are unchanged. The
[comparison check](../../../../benchmarks/traditional_analytics/query_surface/overall_workload/boundary.py)
accepts only the reviewed whole sets. Raw identities remain in the receipts.

The initial offline report applied the default parent comparison. The
maintainer specified an observation only. Replaying with `--observation`
and the same four sealed worker folders reproduced this report twice
without executing SQL. The case, pair and resource tables are unchanged.
There is no new baseline. For auditing, the geometric means of four
complete G247/G223 input ratios are **1.248709** for the engine and
**1.278195** for SQL through Arrow. Neither determines eligibility.

`fallback_attempted=false`, `external_engine_invoked=false`,
`claim_gate_status=not_claim_grade`.
