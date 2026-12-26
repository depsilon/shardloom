## ShardLoom by input on the same build

File preparation is separate. Only the full Parquet workflow determines retention.

| Clock in seconds, 111 calls | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014844 | 0.014661 | 0.014511 | 0.014894 |
| Context creation | 0.158446 | 0.156813 | 0.156125 | 0.158838 |
| Registration | 0.000920 | 0.000900 | 0.000894 | 0.000905 |
| Session setup | 0.174209 | 0.172374 | 0.171531 | 0.174637 |
| SQL declaration | 0.042594 | 0.043818 | 0.042471 | 0.043150 |
| Engine execution | 9.563081 | 16.389007 | 13.896840 | 8.999549 |
| Other work inside `collect()` | 0.078130 | 0.192382 | 0.067969 | 0.062385 |
| Public `collect()` | 9.641210 | 16.581389 | 13.964809 | 9.061934 |
| Arrow export | 0.274069 | 0.270757 | 0.270460 | 0.269186 |
| Execution through Arrow | 9.915279 | 16.852146 | 14.235269 | 9.331120 |
| **SQL through Arrow** | 9.957873 | 16.895964 | 14.277740 | 9.374270 |
| **With session setup** | 10.132082 | 17.068338 | 14.449271 | 9.548907 |

### Engine execution by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.098779 | 0.552825 | 0.648607 | 0.259601 |
| Filters | 10 | 0.135344 | 0.240225 | 0.185336 | 0.086091 |
| Grouping | 25 | 1.171519 | 1.967693 | 1.636502 | 1.138446 |
| Distinct | 5 | 0.169610 | 0.183763 | 0.206300 | 0.155457 |
| Top-K | 9 | 0.560417 | 1.385454 | 1.816809 | 0.796941 |
| Joins | 24 | 1.329465 | 3.331079 | 1.844209 | 1.258873 |
| Sets | 2 | 0.148148 | 0.157030 | 0.137522 | 0.090047 |
| Windows | 1 | 0.041262 | 0.096968 | 0.041060 | 0.043946 |
| Wide scans | 4 | 0.606502 | 0.001037 | 0.778553 | 0.442380 |
| TPC-H | 22 | 5.302034 | 8.472934 | 6.601943 | 4.727768 |

### SQL through Arrow by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.252855 | 0.718346 | 0.797014 | 0.408504 |
| Filters | 10 | 0.142779 | 0.255052 | 0.192070 | 0.092601 |
| Grouping | 25 | 1.239004 | 2.049735 | 1.700918 | 1.202480 |
| Distinct | 5 | 0.173114 | 0.191137 | 0.209428 | 0.158491 |
| Top-K | 9 | 0.568331 | 1.408790 | 1.823421 | 0.802984 |
| Joins | 24 | 1.348402 | 3.366656 | 1.861237 | 1.275238 |
| Sets | 2 | 0.149613 | 0.159842 | 0.138861 | 0.091350 |
| Windows | 1 | 0.042024 | 0.098341 | 0.041689 | 0.044577 |
| Wide scans | 4 | 0.661411 | 0.065528 | 0.832264 | 0.495260 |
| TPC-H | 22 | 5.380340 | 8.582537 | 6.680837 | 4.802784 |

## Matched answers on local inputs and saved competitors (109)

| Clock in seconds | ShardLoom Parquet | ShardLoom Direct Vortex | ShardLoom ORC | ShardLoom Arrow IPC | Polars Parquet | DuckDB Parquet | DataFusion Parquet |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Imports | 0.014844 | 0.014661 | 0.014511 | 0.014894 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.158446 | 0.156813 | 0.156125 | 0.158838 | 0.000368 | 0.052136 | 0.002136 |
| Registration | 0.000920 | 0.000900 | 0.000894 | 0.000905 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.174209 | 0.172374 | 0.171531 | 0.174637 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.037606 | 0.039144 | 0.037853 | 0.037972 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 9.043598 | 15.753628 | 13.283922 | 8.483467 | — | — | — |
| Other work inside `collect()` | 0.075957 | 0.188091 | 0.066017 | 0.060454 | — | — | — |
| Public `collect()` | 9.119555 | 15.941719 | 13.349940 | 8.543920 | 2.318495 | — | — |
| Arrow export | 0.226860 | 0.221032 | 0.221620 | 0.222392 | 0.214507 | — | — |
| Execution through Arrow | 9.346415 | 16.162751 | 13.571559 | 8.766313 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 9.384021 | 16.201895 | 13.609412 | 8.804285 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 9.558230 | 16.374269 | 13.780943 | 8.978922 | 2.863094 | 3.470457 | 3.330499 |

## Local Parquet timing on 109 common answers

| Clock in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014844 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.158446 | 0.000368 | 0.052136 | 0.002136 |
| Parquet registration | 0.000920 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.174209 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.037606 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 9.043598 | — | — | — |
| Other work inside `collect()` | 0.075957 | — | — | — |
| Public `collect()` | 9.119555 | 2.318495 | — | — |
| Arrow export | 0.226860 | 0.214507 | — | — |
| Execution through Arrow | 9.346415 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 9.384021 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 9.558230 | 2.863094 | 3.470457 | 3.330499 |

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
| Selective joins and late payloads | 11 | 2.522654 | 0.332927 | 2.189727 | 30.9% |
| Repeated inputs and subqueries | 9 | 2.191520 | 0.192092 | 1.999427 | 28.2% |
| Grouping and DISTINCT | 30 | 1.461327 | 0.638792 | 0.822535 | 11.6% |
| Direct joins, outer joins and fanout | 22 | 1.091557 | 0.429731 | 0.661826 | 9.3% |
| Wide scans | 4 | 0.661411 | 0.204993 | 0.456418 | 6.4% |
| Top-K | 9 | 0.568331 | 0.263112 | 0.305219 | 4.3% |
| Decimal and conditional reductions | 2 | 0.299950 | 0.032820 | 0.267131 | 3.8% |
| Lookups and filters | 19 | 0.395635 | 0.158682 | 0.236952 | 3.3% |
| Sets | 2 | 0.149613 | 0.036130 | 0.113483 | 1.6% |
| Windows | 1 | 0.042024 | 0.004359 | 0.037665 | 0.5% |
| **All common answers** | 109 | 9.384021 | 2.293637 | 7.090384 | 100.0% |

## ShardLoom query time by family

Each statement appears once. Engine time covers prepared query execution, including
input reads, decoding, operators, output construction, validation and certification.
A join in a TPC-H statement stays in TPC-H. The rows group whole queries.
Share uses the common cohort’s total engine time. The four time components
add to SQL through Arrow before rounding. Session setup is separate.

| Query family | Cases | Engine share | SQL declaration, s | Engine, s | Other collect, s | Arrow, s | SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| TPC-H | 21 | 53.25% | 0.003901 | 4.815679 | 0.018955 | 0.001779 | 4.840315 |
| Joins | 24 | 14.70% | 0.003235 | 1.329465 | 0.014201 | 0.001500 | 1.348402 |
| Grouping | 24 | 12.59% | 0.007635 | 1.138391 | 0.013716 | 0.045436 | 1.205178 |
| Wide scans | 4 | 6.71% | 0.004897 | 0.606502 | 0.004486 | 0.045526 | 0.661411 |
| Top-K | 9 | 6.20% | 0.001121 | 0.560417 | 0.006090 | 0.000703 | 0.568331 |
| Distinct | 5 | 1.88% | 0.000618 | 0.169610 | 0.002579 | 0.000307 | 0.173114 |
| Sets | 2 | 1.64% | 0.000265 | 0.148148 | 0.001079 | 0.000122 | 0.149613 |
| Filters | 10 | 1.50% | 0.001457 | 0.135344 | 0.005361 | 0.000617 | 0.142779 |
| Lookups | 9 | 1.09% | 0.014325 | 0.098779 | 0.008935 | 0.130816 | 0.252855 |
| Windows | 1 | 0.46% | 0.000152 | 0.041262 | 0.000555 | 0.000055 | 0.042024 |
| **All common answers** | 109 | 100.00% | 0.037606 | 9.043598 | 0.075957 | 0.226860 | 9.384021 |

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
| TPC-H (21) | 4.840315 | 0.552114 | 0.697298 | 0.739641 |
| Standard (80) | 4.053655 | 1.686237 | 2.184582 | 1.813931 |
| Constrained (8) | 0.490052 | 0.302932 | 0.346990 | 0.393777 |

## Query families on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H (21) | 4.840315 | 0.552114 | 0.697298 | 0.739641 |
| Joins (24) | 1.348402 | 0.488573 | 0.541368 | 0.469454 |
| Grouping (24) | 1.205178 | 0.628147 | 0.714763 | 0.756354 |
| Wide scans (4) | 0.661411 | 0.245560 | 0.386887 | 0.254965 |
| Top-K (9) | 0.568331 | 0.259313 | 0.410632 | 0.390498 |
| Lookups (9) | 0.252855 | 0.194148 | 0.226643 | 0.143170 |
| Distinct (5) | 0.173114 | 0.062900 | 0.094539 | 0.057761 |
| Sets (2) | 0.149613 | 0.040427 | 0.061786 | 0.039111 |
| Filters (10) | 0.142779 | 0.065741 | 0.089436 | 0.086885 |
| Windows (1) | 0.042024 | 0.004359 | 0.005518 | 0.009512 |

## Original categories on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H query workload (21) | 4.840315 | 0.552114 | 0.697298 | 0.739641 |
| Distribution sensitivity (33) | 1.308591 | 0.697738 | 0.805437 | 0.632589 |
| Join scale & fanout (16) | 1.093165 | 0.349980 | 0.400698 | 0.338066 |
| Projection & width (12) | 0.970325 | 0.436603 | 0.714045 | 0.591200 |
| Constrained memory (8) | 0.490052 | 0.302932 | 0.346990 | 0.393777 |
| Event analytics mix (11) | 0.357282 | 0.102966 | 0.135910 | 0.143847 |
| Operational BI mix (8) | 0.324292 | 0.098949 | 0.128492 | 0.108228 |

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
| SQL through Arrow | 9.969464 | 9.957873 | -0.011591 |
| Including session setup | 10.143344 | 10.132082 | -0.011262 |

**Retain** on the SQL-through-Arrow total.
