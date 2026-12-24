## ShardLoom by input on the same build

File preparation is separate. Only the full Parquet workflow determines retention.

| Clock in seconds, 111 calls | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014615 | 0.014372 | 0.014483 | 0.014786 |
| Context creation | 0.156025 | 0.155960 | 0.155590 | 0.158794 |
| Registration | 0.000893 | 0.000899 | 0.000895 | 0.000904 |
| Session setup | 0.171532 | 0.171232 | 0.170968 | 0.174485 |
| SQL declaration | 0.041923 | 0.043368 | 0.041920 | 0.042209 |
| Engine execution | 10.604979 | 18.808321 | 15.052924 | 9.966457 |
| Other work inside `collect()` | 0.077484 | 0.192144 | 0.067976 | 0.062448 |
| Public `collect()` | 10.682463 | 19.000465 | 15.120900 | 10.028905 |
| Arrow export | 0.275886 | 0.269764 | 0.272179 | 0.282270 |
| Execution through Arrow | 10.958350 | 19.270229 | 15.393079 | 10.311175 |
| **SQL through Arrow** | 11.000273 | 19.313597 | 15.434999 | 10.353384 |
| **With session setup** | 11.171805 | 19.484829 | 15.605966 | 10.527868 |

### Engine execution by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.096647 | 0.556278 | 0.651463 | 0.261521 |
| Filters | 10 | 0.135584 | 0.241240 | 0.187979 | 0.088387 |
| Grouping | 25 | 1.170499 | 1.986135 | 1.644706 | 1.169681 |
| Distinct | 5 | 0.163524 | 0.183052 | 0.196402 | 0.148136 |
| Top-K | 9 | 0.561246 | 1.397114 | 1.798904 | 0.795342 |
| Joins | 24 | 1.338321 | 3.351826 | 1.851177 | 1.280083 |
| Sets | 2 | 0.172810 | 0.155308 | 0.155213 | 0.120955 |
| Windows | 1 | 0.039583 | 0.094206 | 0.040598 | 0.041241 |
| Wide scans | 4 | 0.596981 | 0.001071 | 0.769449 | 0.431604 |
| TPC-H | 22 | 6.329785 | 10.842091 | 7.757033 | 5.629508 |

### SQL through Arrow by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.246696 | 0.721138 | 0.800574 | 0.413482 |
| Filters | 10 | 0.143156 | 0.255888 | 0.194685 | 0.094902 |
| Grouping | 25 | 1.238281 | 2.068532 | 1.709007 | 1.237108 |
| Distinct | 5 | 0.166974 | 0.190364 | 0.199475 | 0.151142 |
| Top-K | 9 | 0.569022 | 1.420518 | 1.805639 | 0.801335 |
| Joins | 24 | 1.357298 | 3.387473 | 1.867986 | 1.296628 |
| Sets | 2 | 0.174321 | 0.158069 | 0.156528 | 0.122346 |
| Windows | 1 | 0.040314 | 0.095550 | 0.041242 | 0.041853 |
| Wide scans | 4 | 0.653389 | 0.064706 | 0.823823 | 0.484658 |
| TPC-H | 22 | 6.410822 | 10.951359 | 7.836040 | 5.709930 |

## Matched answers on local inputs and saved competitors (109)

| Clock in seconds | ShardLoom Parquet | ShardLoom Direct Vortex | ShardLoom ORC | ShardLoom Arrow IPC | Polars Parquet | DuckDB Parquet | DataFusion Parquet |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Imports | 0.014615 | 0.014372 | 0.014483 | 0.014786 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.156025 | 0.155960 | 0.155590 | 0.158794 | 0.000368 | 0.052136 | 0.002136 |
| Registration | 0.000893 | 0.000899 | 0.000895 | 0.000904 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.171532 | 0.171232 | 0.170968 | 0.174485 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.037293 | 0.038740 | 0.037316 | 0.037420 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 9.990905 | 18.068230 | 14.335749 | 9.335190 | — | — | — |
| Other work inside `collect()` | 0.075445 | 0.187933 | 0.066100 | 0.060612 | — | — | — |
| Public `collect()` | 10.066350 | 18.256163 | 14.401849 | 9.395801 | 2.318495 | — | — |
| Arrow export | 0.225765 | 0.220213 | 0.222949 | 0.229858 | 0.214507 | — | — |
| Execution through Arrow | 10.292115 | 18.476376 | 14.624798 | 9.625659 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 10.329408 | 18.515116 | 14.662114 | 9.663080 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 10.500941 | 18.686347 | 14.833082 | 9.837564 | 2.863094 | 3.470457 | 3.330499 |

## Local Parquet timing on 109 common answers

| Clock in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014615 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.156025 | 0.000368 | 0.052136 | 0.002136 |
| Parquet registration | 0.000893 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.171532 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.037293 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 9.990905 | — | — | — |
| Other work inside `collect()` | 0.075445 | — | — | — |
| Public `collect()` | 10.066350 | 2.318495 | — | — |
| Arrow export | 0.225765 | 0.214507 | — | — |
| Execution through Arrow | 10.292115 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 10.329408 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 10.500941 | 2.863094 | 3.470457 | 3.330499 |

The SQL-through-Arrow row governs trials. It includes declaration, collection and export.
The last row adds each represented session’s setup once. A dash means the API does
not expose a comparable split. These are sums of measured calls. Warmups, retries
and query construction outside the clock are absent.

## ShardLoom query time by family

Each statement appears once. Engine time covers prepared query execution, including
input reads, decoding, operators, output construction, validation and certification.
A join in a TPC-H statement stays in TPC-H. The rows group whole queries.
Share uses the common cohort’s total engine time. The four time components
add to SQL through Arrow before rounding. Session setup is separate.

| Query family | Cases | Engine share | SQL declaration, s | Engine, s | Other collect, s | Arrow, s | SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| TPC-H | 21 | 57.55% | 0.004125 | 5.749731 | 0.019027 | 0.001777 | 5.774660 |
| Joins | 24 | 13.40% | 0.003294 | 1.338321 | 0.014160 | 0.001522 | 1.357298 |
| Grouping | 24 | 11.38% | 0.007525 | 1.136478 | 0.013506 | 0.046069 | 1.203578 |
| Wide scans | 4 | 5.98% | 0.004831 | 0.596981 | 0.004439 | 0.047138 | 0.653389 |
| Top-K | 9 | 5.62% | 0.001077 | 0.561246 | 0.005976 | 0.000724 | 0.569022 |
| Sets | 2 | 1.73% | 0.000269 | 0.172810 | 0.001115 | 0.000128 | 0.174321 |
| Distinct | 5 | 1.64% | 0.000616 | 0.163524 | 0.002544 | 0.000290 | 0.166974 |
| Filters | 10 | 1.36% | 0.001465 | 0.135584 | 0.005479 | 0.000629 | 0.143156 |
| Lookups | 9 | 0.97% | 0.013950 | 0.096647 | 0.008665 | 0.127434 | 0.246696 |
| Windows | 1 | 0.40% | 0.000140 | 0.039583 | 0.000536 | 0.000055 | 0.040314 |
| **All common answers** | 109 | 100.00% | 0.037293 | 9.990905 | 0.075445 | 0.225765 | 10.329408 |

## Coverage on all 111 cases

| Status | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| pass | 110 | 110 | 110 | 109 |
| semantics | 1 | 1 | 1 | 1 |
| mismatch | 0 | 0 | 0 | 1 |
| error | 0 | 0 | 0 | 0 |
| timeout | 0 | 0 | 0 | 0 |

## Workloads on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H (21) | 5.774660 | 0.552114 | 0.697298 | 0.739641 |
| Standard (80) | 4.067698 | 1.686237 | 2.184582 | 1.813931 |
| Constrained (8) | 0.487050 | 0.302932 | 0.346990 | 0.393777 |

## Query families on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H (21) | 5.774660 | 0.552114 | 0.697298 | 0.739641 |
| Joins (24) | 1.357298 | 0.488573 | 0.541368 | 0.469454 |
| Grouping (24) | 1.203578 | 0.628147 | 0.714763 | 0.756354 |
| Wide scans (4) | 0.653389 | 0.245560 | 0.386887 | 0.254965 |
| Top-K (9) | 0.569022 | 0.259313 | 0.410632 | 0.390498 |
| Lookups (9) | 0.246696 | 0.194148 | 0.226643 | 0.143170 |
| Sets (2) | 0.174321 | 0.040427 | 0.061786 | 0.039111 |
| Distinct (5) | 0.166974 | 0.062900 | 0.094539 | 0.057761 |
| Filters (10) | 0.143156 | 0.065741 | 0.089436 | 0.086885 |
| Windows (1) | 0.040314 | 0.004359 | 0.005518 | 0.009512 |

## Original categories on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H query workload (21) | 5.774660 | 0.552114 | 0.697298 | 0.739641 |
| Distribution sensitivity (33) | 1.300170 | 0.697738 | 0.805437 | 0.632589 |
| Join scale & fanout (16) | 1.100569 | 0.349980 | 0.400698 | 0.338066 |
| Projection & width (12) | 0.960798 | 0.436603 | 0.714045 | 0.591200 |
| Constrained memory (8) | 0.487050 | 0.302932 | 0.346990 | 0.393777 |
| Event analytics mix (11) | 0.370176 | 0.102966 | 0.135910 | 0.143847 |
| Operational BI mix (8) | 0.335985 | 0.098949 | 0.128492 | 0.108228 |

## Supplied Linux run

| Sum of SQL-through-Arrow medians in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| Standard (80) | 23.812932 | 4.838432 | 5.287766 | 5.654170 |
| Constrained (8) | 3.318697 | 1.022512 | 1.080204 | 1.236675 |
| TPC-H (1) | 1.291782 | 0.037937 | 0.045815 | 0.059169 |
| All (89) | 28.423411 | 5.898881 | 6.413785 | 6.950014 |

## ShardLoom decision on all 111 verified calls

SQL through Arrow includes the independently checked truncating cast. The cross-engine table above excludes different answers.

| Clock in seconds | Parent | Candidate | Change |
| --- | ---: | ---: | ---: |
| SQL through Arrow | 11.032639 | 11.000273 | -0.032366 |
| Including session setup | 11.205802 | 11.171805 | -0.033997 |

**Retain** on the SQL-through-Arrow total.
