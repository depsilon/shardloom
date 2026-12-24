# Selected decimal values in the shared engine

[Timing tables](timings.md) · [111 cases](cases.csv) ·
[Decision and identities](environment.json) · [Parent](../first-use/README.md) ·
[Evidence behind the change](../shared-execution/README.md) ·
[Replay](../../../../benchmarks/traditional_analytics/query_surface/overall_workload/README.md)

**Retain `0bdc7f0409527e2dd0f60c7b963f018f77f7fdb1`.** One execution of
each verified Parquet statement took 19.501098 s from SQL declaration
through Arrow return, down 8.881060 s (31.29%). There were 102 faster
and nine slower calls. The largest increase was 2.145 ms on the skewed
filtered Top-K. Preserve those increases and the complete parent.

## What changed

The existing [decimal copier](../../../../shardloom-vortex/src/local_primitives/native_payload_decimal.rs)
and [key preparation](../../../../shardloom-vortex/src/local_primitives/native_payload_storage.rs)
share a checked view of resident non-nullable Vortex i128 coefficients.
A one-child chunk or slice can retain a filter over a decimal field.
Walk the mask once for the requested span. For a dictionary with resident
integer codes, resolve only requested values. Neither case needs to
materialize all siblings. Credit the output buffer, preserve missing
positions and cancellation, and leave unobserved coefficient checks
until a consumer requires them. Other physical forms retain the same
general native owner. The change uses no query text, file name, family
selector or alternate executor.

A [Parquet fixture](../../../../shardloom-vortex/src/local_primitive_relational_source_demand_count_tests.rs)
verified 32 selected decimal coefficients out of 96 in each of a scan
predicate, a relational filter and its compact form. That fixture exposed
a filter. [Separate controls](../../../../shardloom-vortex/src/local_primitives/native_payload_copy_tests.rs)
cover dictionary codes. [Selection tests](../../../../shardloom-vortex/src/local_primitives/native_payload_decimal_tests.rs)
check slices, hidden invalid values, deferred validation and retained
credit. These observations establish the mechanism on ordinary inputs.
Scored runs have no extra counters. They do not attribute every difference
to one wrapper or isolate the impact of the two callers.

## Full local decision

| Seconds | First-use parent | Selected decimals |
| --- | ---: | ---: |
| Six session setups | 0.206182 | 0.177386 |
| SQL declaration | 0.050606 | 0.043116 |
| Engine execution | 27.973598 | 19.112911 |
| Other collection | 0.083285 | 0.078032 |
| Public collection | 28.056883 | 19.190944 |
| Arrow export | 0.274668 | 0.267038 |
| **SQL through Arrow, 111** | **28.382157** | **19.501098** |
| Including session setup | 28.588340 | 19.678484 |
| Comparable 110 | 28.347048 | 19.467301 |
| Common 109 | 25.969475 | 18.659669 |
| Original 89 | 9.267103 | 8.885421 |

The 111 include the independently checked truncating cast. All 13
buckets matched. The four-engine comparison uses the 109 shared answers,
excluding that cast and the DataFusion Q01 mismatch. Competitor results
were reused. Keep the same 17 inputs, six sessions, exact statements,
worker and memory ceilings and deadlines. No warmup or repeated call.

| Family | Calls | Parent, s | Selected, s | Change, s | Share of selected SQL through Arrow |
| --- | ---: | ---: | ---: | ---: | ---: |
| TPC-H | 22 | 19.421825 | 10.911301 | -8.510525 | 55.95% |
| Joins | 24 | 3.531614 | 3.452309 | -0.079305 | 17.70% |
| Grouping | 25 | 2.231952 | 2.045640 | -0.186313 | 10.49% |
| Top-K | 9 | 1.134409 | 1.118129 | -0.016279 | 5.73% |
| Wide scans | 4 | 0.678564 | 0.644052 | -0.034512 | 3.30% |
| Distinct | 5 | 0.565586 | 0.544527 | -0.021059 | 2.79% |
| Sets | 2 | 0.359866 | 0.356767 | -0.003099 | 1.83% |
| Lookups | 9 | 0.272368 | 0.248145 | -0.024223 | 1.27% |
| Filters | 10 | 0.143080 | 0.137413 | -0.005667 | 0.70% |
| Windows | 1 | 0.042893 | 0.042815 | -0.000077 | 0.22% |

Use the case CSV for comparable observations and the decision object in
each environment file for the excluded cast in grouping. Compute deltas
before rounding. TPC-H accounts for 8.511 s of the 8.881 s difference.
Q10 fell from 3.082 to 0.249 s, Q01 from 2.378 to 0.808 s and Q05
from 1.200 to 0.365 s. Q21 still took 2.988 s. Some unrelated queries
moved on this single pass. The split supports prioritization only.

## Checks

- Workspace formatting and Clippy with warnings denied. Feature Clippy,
  five debug controls and 152 optimized feature tests passed.
- 3,437 workspace tests passed with the CSV, TSV, delimited and Avro
  test-name exclusions. Those input campaigns remain paused.
- 17 workload tests, 27 installed-wheel tests, join order and exact
  decimal controls passed. The selected join fixture runs via the five
  public surfaces. The release build passed the harness identity check.
- All 111 returned within their limits with native execution. The
  offline replay reproduced the three generated report files byte for
  byte. The 15 instrumented observations remain separate.
