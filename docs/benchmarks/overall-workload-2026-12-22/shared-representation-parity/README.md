# G246 shared representation parity

[Timing report](timings.md) · [All 444 pairs](pairs.csv) ·
[Case results](cases.csv) · [Build and inputs](environment.json) ·
[Reservations](paired_resources.json) · [Regressions](comparison.md)

**Performance decision — drop.** The 111 Parquet SQL-through-Arrow
workflows took 115.631 ms more (+2.66%) than
[G223](../shared-sealed-dimension-matches/README.md), which stays the
accepted reference. [G245](../shared-physical-execution-decisions/README.md)
remains the Series 3 architectural comparison. The
[Series 4 decision](../../../architecture/universal-physical-execution-parity-2027-01-01.md#4e-integrated-decision)
preserves the implementation for its independently verified correctness
and physical execution coverage. The series stops here for review.

## Supplemental scorecard

Each row uses one call per request per build. The engine runs inside
collection. The workflow adds SQL declaration, collection and Arrow export.
Only the Parquet workflow decides performance retention. The four-input sum
and the geometric mean of four complete input ratios have no decision weight.
A ratio below one means the candidate used less time on that clock.

| Input | Calls | G223 engine, s | G246 engine, s | Change | G223 workflow, s | G246 workflow, s | Change |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Parquet | 111 | 3.943040 | 4.009173 | +1.68% | 4.341663 | 4.457294 | +2.66% |
| Direct Vortex | 111 | 6.920638 | 7.138567 | +3.15% | 7.437812 | 7.704257 | +3.58% |
| ORC | 111 | 5.356318 | 5.198552 | -2.95% | 5.742514 | 5.626722 | -2.02% |
| Arrow IPC | 111 | 3.400636 | 3.818493 | +12.29% | 3.787801 | 4.242387 | +12.00% |
| All inputs | 444 | 19.620632 | 20.164784 | +2.77% | 21.309789 | 22.030660 | +3.38% |

The geometric mean of candidate/parent ratios is **1.033973**
for engine time and **1.039368** for the workflow.
The [family totals](families.csv) include all ten families per input, in
nanoseconds, with signed changes. The [comparison](comparison.md) also
keeps every individual regression, including those offset by faster calls.

| Input | G223 TPC-H engine, s | G246 TPC-H engine, s | Change | Lower engine of 111 | Lower workflow of 111 | Peak bytes at 256 MiB | Peak bytes at 2 GiB |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Parquet | 1.506967 | 1.560621 | +3.56% | 13 | 11 | 119,847,311 | 377,985,381 |
| Direct Vortex | 2.712978 | 2.789295 | +2.81% | 48 | 51 | 16,499,829 | 205,771,962 |
| ORC | 1.978900 | 1.994380 | +0.78% | 80 | 77 | 34,223,767 | 347,974,619 |
| Arrow IPC | 1.221334 | 1.321155 | +8.17% | 33 | 28 | 31,890,040 | 339,439,316 |

TPC-H covers the same 22 analytical statements in each scored input.
Peaks are live native reservations under each grant. The separate
[development comparison](../../evidence/physical-parity-2027-01-01/README.md#integrated-execution)
reports completed specialized work, validation, assembly and decline
reasons on independently verified inputs. Those diagnostics were disabled
in the scored build.

## Interpreting the changes

On Parquet, TPC-H (+62.048 ms), lookups (+33.732 ms) and joins
(+27.269 ms) account for the largest workflow increases. Wide scans
(−53.702 ms) were the only family with a lower Parquet total. Wide
scans (+158.868 ms), lookups (+111.108 ms) and TPC-H (+107.285 ms)
account for most of the increase on IPC. ORC's overall improvement
includes a higher TPC-H engine total. One observation per statement
cannot isolate the effect of individual changes or establish variability.

## Verification

The [frozen procedure](../../../../benchmarks/traditional_analytics/query_surface/overall_workload/README.md)
ran revision `41bd2d2fe2cea4aae7b29279349a90f414f48e5e` on the same installed
ordinary wheel and CLI for all four inputs. Each input used six sessions,
four workers, 256 MiB or 2 GiB and a five-second limit per call. The run
kept the original SQL, input hashes and rival receipts. There were no
warmups, retries, overlapping jobs, rival runs or CPU profiling.

Each input passed 110 ordinary checks and the independent truncating
cast check for all 13 `monthly_like` buckets. The 109-answer comparison
with saved competitors excludes that cast and Q01. Rebuilding the
combined report from the preserved observations reproduced the case
table, environment record and timing report byte for byte.

The [build and verification record](../../evidence/physical-parity-2027-01-01/README.md#integrated-verification)
identifies both sets of release artifacts. Preparation, writer and
delivery controls ran separately and were untimed.

`fallback_attempted=false`, `external_engine_invoked=false` and
`claim_gate_status=not_claim_grade`. No comparative claim follows.
