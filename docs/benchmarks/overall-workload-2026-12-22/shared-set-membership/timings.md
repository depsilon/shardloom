## ShardLoom by input on the same build

File preparation is separate. Only the full Parquet workflow determines retention.

| Clock in seconds, 111 calls | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014572 | 0.014801 | 0.014500 | 0.014486 |
| Context creation | 0.154081 | 0.155168 | 0.156151 | 0.156501 |
| Registration | 0.000885 | 0.000884 | 0.000889 | 0.000900 |
| Session setup | 0.169539 | 0.170852 | 0.171540 | 0.171887 |
| SQL declaration | 0.041515 | 0.043677 | 0.042212 | 0.042504 |
| Engine execution | 6.089032 | 10.774523 | 8.974548 | 5.779059 |
| Other work inside `collect()` | 0.076967 | 0.191049 | 0.067688 | 0.062884 |
| Public `collect()` | 6.165999 | 10.965572 | 9.042236 | 5.841943 |
| Arrow export | 0.274406 | 0.268809 | 0.269564 | 0.273520 |
| Execution through Arrow | 6.440405 | 11.234381 | 9.311799 | 6.115463 |
| **SQL through Arrow** | 6.481920 | 11.278058 | 9.354011 | 6.157967 |
| **With session setup** | 6.651459 | 11.448910 | 9.525551 | 6.329855 |

### Engine execution by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.077087 | 0.449624 | 0.318233 | 0.202958 |
| Filters | 10 | 0.131089 | 0.243895 | 0.180518 | 0.088088 |
| Grouping | 25 | 0.895482 | 1.675283 | 1.461443 | 0.930323 |
| Distinct | 5 | 0.166752 | 0.182501 | 0.201315 | 0.153568 |
| Top-K | 9 | 0.347311 | 1.200951 | 1.122073 | 0.631741 |
| Joins | 24 | 1.300040 | 3.255121 | 1.796317 | 1.240594 |
| Sets | 2 | 0.048729 | 0.075181 | 0.054783 | 0.029482 |
| Windows | 1 | 0.039506 | 0.094020 | 0.041313 | 0.041531 |
| Wide scans | 4 | 0.586473 | 0.000721 | 0.766401 | 0.444233 |
| TPC-H | 22 | 2.496563 | 3.597227 | 3.032152 | 2.016540 |

### SQL through Arrow by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.227850 | 0.616804 | 0.467213 | 0.355611 |
| Filters | 10 | 0.138452 | 0.258361 | 0.187160 | 0.094555 |
| Grouping | 25 | 0.961780 | 1.757361 | 1.525128 | 0.993833 |
| Distinct | 5 | 0.170125 | 0.189488 | 0.204338 | 0.156530 |
| Top-K | 9 | 0.355161 | 1.224027 | 1.128689 | 0.637735 |
| Joins | 24 | 1.318931 | 3.290372 | 1.813172 | 1.257104 |
| Sets | 2 | 0.050198 | 0.077961 | 0.056122 | 0.031328 |
| Windows | 1 | 0.040225 | 0.095436 | 0.041976 | 0.042146 |
| Wide scans | 4 | 0.643701 | 0.064532 | 0.820530 | 0.496262 |
| TPC-H | 22 | 2.575497 | 3.703716 | 3.109683 | 2.092862 |

## Matched answers on local inputs and saved competitors (109)

| Clock in seconds | ShardLoom Parquet | ShardLoom Direct Vortex | ShardLoom ORC | ShardLoom Arrow IPC | Polars Parquet | DuckDB Parquet | DataFusion Parquet |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Imports | 0.014572 | 0.014801 | 0.014500 | 0.014486 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.154081 | 0.155168 | 0.156151 | 0.156501 | 0.000368 | 0.052136 | 0.002136 |
| Registration | 0.000885 | 0.000884 | 0.000889 | 0.000900 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.169539 | 0.170852 | 0.171540 | 0.171887 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.036860 | 0.038962 | 0.037492 | 0.037710 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 5.696022 | 10.261170 | 8.495562 | 5.378284 | — | — | — |
| Other work inside `collect()` | 0.074856 | 0.186743 | 0.065718 | 0.061094 | — | — | — |
| Public `collect()` | 5.770878 | 10.447912 | 8.561280 | 5.439379 | 2.318495 | — | — |
| Arrow export | 0.226206 | 0.222142 | 0.221991 | 0.225146 | 0.214507 | — | — |
| Execution through Arrow | 5.997085 | 10.670055 | 8.783272 | 5.664525 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 6.033945 | 10.709017 | 8.820763 | 5.702235 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 6.203484 | 10.879869 | 8.992303 | 5.874123 | 2.863094 | 3.470457 | 3.330499 |

## Local Parquet timing on 109 common answers

| Clock in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014572 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.154081 | 0.000368 | 0.052136 | 0.002136 |
| Parquet registration | 0.000885 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.169539 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.036860 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 5.696022 | — | — | — |
| Other work inside `collect()` | 0.074856 | — | — | — |
| Public `collect()` | 5.770878 | 2.318495 | — | — |
| Arrow export | 0.226206 | 0.214507 | — | — |
| Execution through Arrow | 5.997085 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 6.033945 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 6.203484 | 2.863094 | 3.470457 | 3.330499 |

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
| Selective joins and late payloads | 11 | 1.509764 | 0.332927 | 1.176837 | 31.5% |
| Direct joins, outer joins and fanout | 22 | 0.984059 | 0.429731 | 0.554328 | 14.8% |
| Grouping and DISTINCT | 30 | 1.181835 | 0.638792 | 0.543043 | 14.5% |
| Repeated inputs and subqueries | 9 | 0.696289 | 0.192092 | 0.504196 | 13.5% |
| Wide scans | 4 | 0.643701 | 0.204993 | 0.438708 | 11.7% |
| Lookups and filters | 19 | 0.366302 | 0.158682 | 0.207620 | 5.6% |
| Decimal and conditional reductions | 2 | 0.206412 | 0.032820 | 0.173593 | 4.6% |
| Top-K | 9 | 0.355161 | 0.263112 | 0.092050 | 2.5% |
| Windows | 1 | 0.040225 | 0.004359 | 0.035866 | 1.0% |
| Sets | 2 | 0.050198 | 0.036130 | 0.014068 | 0.4% |
| **All common answers** | 109 | 6.033945 | 2.293637 | 3.740308 | 100.0% |

## ShardLoom query time by family

Each statement appears once. Engine time covers prepared query execution, including
input reads, decoding, operators, output construction, validation and certification.
A join in a TPC-H statement stays in TPC-H. The rows group whole queries.
Share uses the common cohort’s total engine time. The four time components
add to SQL through Arrow before rounding. Session setup is separate.

| Query family | Cases | Engine share | SQL declaration, s | Engine, s | Other collect, s | Arrow, s | SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| TPC-H | 21 | 37.49% | 0.003924 | 2.135663 | 0.018980 | 0.001787 | 2.160354 |
| Joins | 24 | 22.82% | 0.003345 | 1.300040 | 0.014064 | 0.001482 | 1.318931 |
| Grouping | 24 | 15.16% | 0.007433 | 0.863372 | 0.013311 | 0.044832 | 0.928948 |
| Wide scans | 4 | 10.30% | 0.005005 | 0.586473 | 0.004423 | 0.047800 | 0.643701 |
| Top-K | 9 | 6.10% | 0.001083 | 0.347311 | 0.006002 | 0.000766 | 0.355161 |
| Distinct | 5 | 2.93% | 0.000595 | 0.166752 | 0.002485 | 0.000293 | 0.170125 |
| Filters | 10 | 2.30% | 0.001443 | 0.131089 | 0.005318 | 0.000603 | 0.138452 |
| Lookups | 9 | 1.35% | 0.013624 | 0.077087 | 0.008670 | 0.128469 | 0.227850 |
| Sets | 2 | 0.86% | 0.000261 | 0.048729 | 0.001082 | 0.000125 | 0.050198 |
| Windows | 1 | 0.69% | 0.000148 | 0.039506 | 0.000522 | 0.000049 | 0.040225 |
| **All common answers** | 109 | 100.00% | 0.036860 | 5.696022 | 0.074856 | 0.226206 | 6.033945 |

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
| Standard (80) | 3.486720 | 1.686237 | 2.184582 | 1.813931 |
| TPC-H (21) | 2.160354 | 0.552114 | 0.697298 | 0.739641 |
| Constrained (8) | 0.386871 | 0.302932 | 0.346990 | 0.393777 |

## Query families on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H (21) | 2.160354 | 0.552114 | 0.697298 | 0.739641 |
| Joins (24) | 1.318931 | 0.488573 | 0.541368 | 0.469454 |
| Grouping (24) | 0.928948 | 0.628147 | 0.714763 | 0.756354 |
| Wide scans (4) | 0.643701 | 0.245560 | 0.386887 | 0.254965 |
| Top-K (9) | 0.355161 | 0.259313 | 0.410632 | 0.390498 |
| Lookups (9) | 0.227850 | 0.194148 | 0.226643 | 0.143170 |
| Distinct (5) | 0.170125 | 0.062900 | 0.094539 | 0.057761 |
| Filters (10) | 0.138452 | 0.065741 | 0.089436 | 0.086885 |
| Sets (2) | 0.050198 | 0.040427 | 0.061786 | 0.039111 |
| Windows (1) | 0.040225 | 0.004359 | 0.005518 | 0.009512 |

## Original categories on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H query workload (21) | 2.160354 | 0.552114 | 0.697298 | 0.739641 |
| Join scale & fanout (16) | 1.071346 | 0.349980 | 0.400698 | 0.338066 |
| Distribution sensitivity (33) | 1.040799 | 0.697738 | 0.805437 | 0.632589 |
| Projection & width (12) | 0.819252 | 0.436603 | 0.714045 | 0.591200 |
| Constrained memory (8) | 0.386871 | 0.302932 | 0.346990 | 0.393777 |
| Event analytics mix (11) | 0.316203 | 0.102966 | 0.135910 | 0.143847 |
| Operational BI mix (8) | 0.239121 | 0.098949 | 0.128492 | 0.108228 |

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
| SQL through Arrow | 6.536973 | 6.481920 | -0.055053 |
| Including session setup | 6.706245 | 6.651459 | -0.054786 |

**Retain** on the SQL-through-Arrow total.
