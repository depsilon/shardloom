## ShardLoom by input on the same build

File preparation is separate. Only the full Parquet workflow determines retention.

| Clock in seconds, 111 calls | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014685 | 0.014514 | 0.014475 | 0.014590 |
| Context creation | 0.156747 | 0.155994 | 0.156375 | 0.158205 |
| Registration | 0.000896 | 0.000899 | 0.000897 | 0.000907 |
| Session setup | 0.172328 | 0.171408 | 0.171746 | 0.173702 |
| SQL declaration | 0.042634 | 0.043787 | 0.042491 | 0.042663 |
| Engine execution | 9.084995 | 15.478041 | 13.306340 | 8.518761 |
| Other work inside `collect()` | 0.077531 | 0.192017 | 0.067404 | 0.061905 |
| Public `collect()` | 9.162526 | 15.670058 | 13.373744 | 8.580666 |
| Arrow export | 0.269928 | 0.267229 | 0.269460 | 0.271303 |
| Execution through Arrow | 9.432453 | 15.937286 | 13.643204 | 8.851968 |
| **SQL through Arrow** | 9.475088 | 15.981073 | 13.685696 | 8.894631 |
| **With session setup** | 9.647415 | 16.152482 | 13.857442 | 9.068333 |

### Engine execution by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.098528 | 0.553984 | 0.654852 | 0.252790 |
| Filters | 10 | 0.133629 | 0.242072 | 0.186293 | 0.086286 |
| Grouping | 25 | 1.173661 | 1.985904 | 1.655315 | 1.143088 |
| Distinct | 5 | 0.170682 | 0.185057 | 0.205562 | 0.156966 |
| Top-K | 9 | 0.559012 | 1.393954 | 1.792684 | 0.790818 |
| Joins | 24 | 1.331793 | 3.337925 | 1.842715 | 1.262545 |
| Sets | 2 | 0.147547 | 0.155290 | 0.137225 | 0.089611 |
| Windows | 1 | 0.041309 | 0.094583 | 0.041509 | 0.044040 |
| Wide scans | 4 | 0.605078 | 0.001062 | 0.777808 | 0.439310 |
| TPC-H | 22 | 4.823757 | 7.528210 | 6.012378 | 4.253308 |

### SQL through Arrow by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.248109 | 0.718619 | 0.803156 | 0.401317 |
| Filters | 10 | 0.141056 | 0.256827 | 0.192998 | 0.092738 |
| Grouping | 25 | 1.240902 | 2.068092 | 1.718843 | 1.207094 |
| Distinct | 5 | 0.174137 | 0.192408 | 0.208658 | 0.159996 |
| Top-K | 9 | 0.566870 | 1.417298 | 1.799304 | 0.796760 |
| Joins | 24 | 1.350871 | 3.373465 | 1.859520 | 1.278898 |
| Sets | 2 | 0.149040 | 0.158030 | 0.138579 | 0.090888 |
| Windows | 1 | 0.042040 | 0.095955 | 0.042170 | 0.044701 |
| Wide scans | 4 | 0.660019 | 0.064661 | 0.830966 | 0.492475 |
| TPC-H | 22 | 4.902043 | 7.635717 | 6.091503 | 4.329764 |

## Matched answers on local inputs and saved competitors (109)

| Clock in seconds | ShardLoom Parquet | ShardLoom Direct Vortex | ShardLoom ORC | ShardLoom Arrow IPC | Polars Parquet | DuckDB Parquet | DataFusion Parquet |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Imports | 0.014685 | 0.014514 | 0.014475 | 0.014590 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.156747 | 0.155994 | 0.156375 | 0.158205 | 0.000368 | 0.052136 | 0.002136 |
| Registration | 0.000896 | 0.000899 | 0.000897 | 0.000907 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.172328 | 0.171408 | 0.171746 | 0.173702 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.037911 | 0.039085 | 0.037605 | 0.037683 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 8.682946 | 14.941142 | 12.813446 | 8.111535 | — | — | — |
| Other work inside `collect()` | 0.075467 | 0.187789 | 0.065516 | 0.060089 | — | — | — |
| Public `collect()` | 8.758413 | 15.128931 | 12.878962 | 8.171624 | 2.318495 | — | — |
| Arrow export | 0.222458 | 0.219784 | 0.220433 | 0.222766 | 0.214507 | — | — |
| Execution through Arrow | 8.980871 | 15.348715 | 13.099395 | 8.394390 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 9.018783 | 15.387801 | 13.137000 | 8.432072 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 9.191110 | 15.559209 | 13.308746 | 8.605774 | 2.863094 | 3.470457 | 3.330499 |

## Local Parquet timing on 109 common answers

| Clock in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014685 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.156747 | 0.000368 | 0.052136 | 0.002136 |
| Parquet registration | 0.000896 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.172328 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.037911 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 8.682946 | — | — | — |
| Other work inside `collect()` | 0.075467 | — | — | — |
| Public `collect()` | 8.758413 | 2.318495 | — | — |
| Arrow export | 0.222458 | 0.214507 | — | — |
| Execution through Arrow | 8.980871 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 9.018783 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 9.191110 | 2.863094 | 3.470457 | 3.330499 |

The SQL-through-Arrow row governs trials. It includes declaration, collection and export.
The last row adds each represented session’s setup once. A dash means the API does
not expose a comparable split. These are sums of measured calls. Warmups, retries
and query construction outside the clock are absent.

## Where to investigate first

Each common answer contributes one Parquet workflow. The reference is the fastest
eligible local rival on that request. The 256 MiB cases compare with DuckDB and
DataFusion only. Negative gaps count toward the net total. These are whole-query
differences, so a large gap calls for investigation and does not predict the gain.

| Shared work to investigate | Calls | ShardLoom, s | Reference, s | Net gap, s | Share of gap |
| --- | ---: | ---: | ---: | ---: | ---: |
| Selective joins and late payloads | 11 | 2.385492 | 0.332927 | 2.052565 | 30.5% |
| Repeated inputs and subqueries | 9 | 1.970880 | 0.192092 | 1.778788 | 26.4% |
| Grouping and DISTINCT | 30 | 1.464591 | 0.638792 | 0.825799 | 12.3% |
| Direct joins, outer joins and fanout | 22 | 1.093614 | 0.429731 | 0.663883 | 9.9% |
| Wide scans | 4 | 0.660019 | 0.204993 | 0.455026 | 6.8% |
| Top-K | 9 | 0.566870 | 0.263112 | 0.303758 | 4.5% |
| Decimal and conditional reductions | 2 | 0.297072 | 0.032820 | 0.264252 | 3.9% |
| Lookups and filters | 19 | 0.389166 | 0.158682 | 0.230484 | 3.4% |
| Sets | 2 | 0.149040 | 0.036130 | 0.112910 | 1.7% |
| Windows | 1 | 0.042040 | 0.004359 | 0.037681 | 0.6% |
| **All common answers** | 109 | 9.018783 | 2.293637 | 6.725146 | 100.0% |

## ShardLoom query time by family

Each statement appears once. Engine time covers prepared query execution, including
input reads, decoding, operators, output construction, validation and certification.
A join in a TPC-H statement stays in TPC-H. The rows group whole queries.
Share uses the common cohort’s total engine time. The four time components
add to SQL through Arrow before rounding. Session setup is separate.

| Query family | Cases | Engine share | SQL declaration, s | Engine, s | Other collect, s | Arrow, s | SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| TPC-H | 21 | 51.31% | 0.004059 | 4.454825 | 0.018917 | 0.001775 | 4.479575 |
| Joins | 24 | 15.34% | 0.003318 | 1.331793 | 0.014217 | 0.001543 | 1.350871 |
| Grouping | 24 | 13.14% | 0.007624 | 1.140545 | 0.013667 | 0.045230 | 1.207065 |
| Wide scans | 4 | 6.97% | 0.004961 | 0.605078 | 0.004414 | 0.045566 | 0.660019 |
| Top-K | 9 | 6.44% | 0.001103 | 0.559012 | 0.006037 | 0.000718 | 0.566870 |
| Distinct | 5 | 1.97% | 0.000603 | 0.170682 | 0.002537 | 0.000315 | 0.174137 |
| Sets | 2 | 1.70% | 0.000263 | 0.147547 | 0.001102 | 0.000128 | 0.149040 |
| Filters | 10 | 1.54% | 0.001457 | 0.133629 | 0.005327 | 0.000644 | 0.141056 |
| Lookups | 9 | 1.13% | 0.014377 | 0.098528 | 0.008712 | 0.126492 | 0.248109 |
| Windows | 1 | 0.48% | 0.000146 | 0.041309 | 0.000537 | 0.000049 | 0.042040 |
| **All common answers** | 109 | 100.00% | 0.037911 | 8.682946 | 0.075467 | 0.222458 | 9.018783 |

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
| TPC-H (21) | 4.479575 | 0.552114 | 0.697298 | 0.739641 |
| Standard (80) | 4.049788 | 1.686237 | 2.184582 | 1.813931 |
| Constrained (8) | 0.489420 | 0.302932 | 0.346990 | 0.393777 |

## Query families on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H (21) | 4.479575 | 0.552114 | 0.697298 | 0.739641 |
| Joins (24) | 1.350871 | 0.488573 | 0.541368 | 0.469454 |
| Grouping (24) | 1.207065 | 0.628147 | 0.714763 | 0.756354 |
| Wide scans (4) | 0.660019 | 0.245560 | 0.386887 | 0.254965 |
| Top-K (9) | 0.566870 | 0.259313 | 0.410632 | 0.390498 |
| Lookups (9) | 0.248109 | 0.194148 | 0.226643 | 0.143170 |
| Distinct (5) | 0.174137 | 0.062900 | 0.094539 | 0.057761 |
| Sets (2) | 0.149040 | 0.040427 | 0.061786 | 0.039111 |
| Filters (10) | 0.141056 | 0.065741 | 0.089436 | 0.086885 |
| Windows (1) | 0.042040 | 0.004359 | 0.005518 | 0.009512 |

## Original categories on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H query workload (21) | 4.479575 | 0.552114 | 0.697298 | 0.739641 |
| Distribution sensitivity (33) | 1.308378 | 0.697738 | 0.805437 | 0.632589 |
| Join scale & fanout (16) | 1.093984 | 0.349980 | 0.400698 | 0.338066 |
| Projection & width (12) | 0.967770 | 0.436603 | 0.714045 | 0.591200 |
| Constrained memory (8) | 0.489420 | 0.302932 | 0.346990 | 0.393777 |
| Event analytics mix (11) | 0.356112 | 0.102966 | 0.135910 | 0.143847 |
| Operational BI mix (8) | 0.323543 | 0.098949 | 0.128492 | 0.108228 |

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
| SQL through Arrow | 9.552010 | 9.475088 | -0.076922 |
| Including session setup | 9.725373 | 9.647415 | -0.077957 |

**Retain** on the SQL-through-Arrow total.
