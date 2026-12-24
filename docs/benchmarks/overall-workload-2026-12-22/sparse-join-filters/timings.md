## ShardLoom by input on the same build

File preparation is separate. Only the full Parquet workflow determines retention.

| Clock in seconds, 111 calls | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014623 | 0.014502 | 0.014532 | 0.014653 |
| Context creation | 0.158073 | 0.155420 | 0.155963 | 0.158075 |
| Registration | 0.000914 | 0.000891 | 0.000905 | 0.000903 |
| Session setup | 0.173610 | 0.170813 | 0.171400 | 0.173631 |
| SQL declaration | 0.042853 | 0.044236 | 0.041956 | 0.042606 |
| Engine execution | 11.298729 | 19.264376 | 15.787342 | 10.589805 |
| Other work inside `collect()` | 0.078012 | 0.196408 | 0.067572 | 0.062638 |
| Public `collect()` | 11.376740 | 19.460784 | 15.854914 | 10.652442 |
| Arrow export | 0.276011 | 0.269365 | 0.270889 | 0.276072 |
| Execution through Arrow | 11.652751 | 19.730149 | 16.125804 | 10.928514 |
| **SQL through Arrow** | 11.695604 | 19.774385 | 16.167760 | 10.971120 |
| **With session setup** | 11.869214 | 19.945198 | 16.339160 | 11.144751 |

### Engine execution by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.098275 | 0.551910 | 0.655996 | 0.252811 |
| Filters | 10 | 0.135100 | 0.237292 | 0.183497 | 0.086186 |
| Grouping | 25 | 1.170845 | 1.982834 | 1.643476 | 1.166005 |
| Distinct | 5 | 0.164862 | 0.184394 | 0.198200 | 0.146940 |
| Top-K | 9 | 0.562568 | 1.389073 | 1.803428 | 0.790257 |
| Joins | 24 | 1.339968 | 3.362552 | 1.845531 | 1.266358 |
| Sets | 2 | 0.350640 | 0.157305 | 0.337704 | 0.286851 |
| Windows | 1 | 0.039216 | 0.095854 | 0.040491 | 0.041107 |
| Wide scans | 4 | 0.599273 | 0.001074 | 0.774553 | 0.428024 |
| TPC-H | 22 | 6.837982 | 11.302089 | 8.304466 | 6.125265 |

### SQL through Arrow by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.249280 | 0.717294 | 0.804596 | 0.404861 |
| Filters | 10 | 0.142672 | 0.252139 | 0.190155 | 0.092811 |
| Grouping | 25 | 1.237939 | 2.065288 | 1.707564 | 1.230689 |
| Distinct | 5 | 0.168283 | 0.191717 | 0.201227 | 0.149900 |
| Top-K | 9 | 0.570478 | 1.412341 | 1.810094 | 0.796169 |
| Joins | 24 | 1.358954 | 3.398412 | 1.862372 | 1.282772 |
| Sets | 2 | 0.352134 | 0.160122 | 0.339076 | 0.288202 |
| Windows | 1 | 0.039947 | 0.097247 | 0.041132 | 0.041808 |
| Wide scans | 4 | 0.655045 | 0.064751 | 0.828205 | 0.481689 |
| TPC-H | 22 | 6.920872 | 11.415074 | 8.383338 | 6.202219 |

## Matched answers on local inputs and saved competitors (109)

| Clock in seconds | ShardLoom Parquet | ShardLoom Direct Vortex | ShardLoom ORC | ShardLoom Arrow IPC | Polars Parquet | DuckDB Parquet | DataFusion Parquet |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Imports | 0.014623 | 0.014502 | 0.014532 | 0.014653 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.158073 | 0.155420 | 0.155963 | 0.158075 | 0.000368 | 0.052136 | 0.002136 |
| Registration | 0.000914 | 0.000891 | 0.000905 | 0.000903 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.173610 | 0.170813 | 0.171400 | 0.173631 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.037683 | 0.039525 | 0.037295 | 0.037551 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 10.677290 | 18.527316 | 15.066377 | 9.963877 | — | — | — |
| Other work inside `collect()` | 0.075867 | 0.192174 | 0.065657 | 0.060750 | — | — | — |
| Public `collect()` | 10.753158 | 18.719490 | 15.132033 | 10.024627 | 2.318495 | — | — |
| Arrow export | 0.224778 | 0.220342 | 0.221940 | 0.227352 | 0.214507 | — | — |
| Execution through Arrow | 10.977935 | 18.939831 | 15.353974 | 10.251980 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 11.015618 | 18.979356 | 15.391269 | 10.289530 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 11.189228 | 19.150169 | 15.562669 | 10.463161 | 2.863094 | 3.470457 | 3.330499 |

## Local Parquet timing on 109 common answers

| Clock in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014623 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.158073 | 0.000368 | 0.052136 | 0.002136 |
| Parquet registration | 0.000914 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.173610 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.037683 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 10.677290 | — | — | — |
| Other work inside `collect()` | 0.075867 | — | — | — |
| Public `collect()` | 10.753158 | 2.318495 | — | — |
| Arrow export | 0.224778 | 0.214507 | — | — |
| Execution through Arrow | 10.977935 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 11.015618 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 11.189228 | 2.863094 | 3.470457 | 3.330499 |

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
| TPC-H | 21 | 58.54% | 0.004128 | 6.250594 | 0.019085 | 0.001818 | 6.275625 |
| Joins | 24 | 12.55% | 0.003265 | 1.339968 | 0.014188 | 0.001533 | 1.358954 |
| Grouping | 24 | 10.65% | 0.007634 | 1.136794 | 0.013633 | 0.045139 | 1.203201 |
| Wide scans | 4 | 5.61% | 0.005080 | 0.599273 | 0.004507 | 0.046186 | 0.655045 |
| Top-K | 9 | 5.27% | 0.001108 | 0.562568 | 0.006083 | 0.000719 | 0.570478 |
| Sets | 2 | 3.28% | 0.000253 | 0.350640 | 0.001105 | 0.000135 | 0.352134 |
| Distinct | 5 | 1.54% | 0.000596 | 0.164862 | 0.002525 | 0.000299 | 0.168283 |
| Filters | 10 | 1.27% | 0.001472 | 0.135100 | 0.005490 | 0.000610 | 0.142672 |
| Lookups | 9 | 0.92% | 0.014008 | 0.098275 | 0.008715 | 0.128282 | 0.249280 |
| Windows | 1 | 0.37% | 0.000139 | 0.039216 | 0.000536 | 0.000056 | 0.039947 |
| **All common answers** | 109 | 100.00% | 0.037683 | 10.677290 | 0.075867 | 0.224778 | 11.015618 |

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
| TPC-H (21) | 6.275625 | 0.552114 | 0.697298 | 0.739641 |
| Standard (80) | 4.253267 | 1.686237 | 2.184582 | 1.813931 |
| Constrained (8) | 0.486727 | 0.302932 | 0.346990 | 0.393777 |

## Query families on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H (21) | 6.275625 | 0.552114 | 0.697298 | 0.739641 |
| Joins (24) | 1.358954 | 0.488573 | 0.541368 | 0.469454 |
| Grouping (24) | 1.203201 | 0.628147 | 0.714763 | 0.756354 |
| Wide scans (4) | 0.655045 | 0.245560 | 0.386887 | 0.254965 |
| Top-K (9) | 0.570478 | 0.259313 | 0.410632 | 0.390498 |
| Sets (2) | 0.352134 | 0.040427 | 0.061786 | 0.039111 |
| Lookups (9) | 0.249280 | 0.194148 | 0.226643 | 0.143170 |
| Distinct (5) | 0.168283 | 0.062900 | 0.094539 | 0.057761 |
| Filters (10) | 0.142672 | 0.065741 | 0.089436 | 0.086885 |
| Windows (1) | 0.039947 | 0.004359 | 0.005518 | 0.009512 |

## Original categories on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H query workload (21) | 6.275625 | 0.552114 | 0.697298 | 0.739641 |
| Distribution sensitivity (33) | 1.301795 | 0.697738 | 0.805437 | 0.632589 |
| Join scale & fanout (16) | 1.102974 | 0.349980 | 0.400698 | 0.338066 |
| Projection & width (12) | 0.963423 | 0.436603 | 0.714045 | 0.591200 |
| Constrained memory (8) | 0.486727 | 0.302932 | 0.346990 | 0.393777 |
| Event analytics mix (11) | 0.442920 | 0.102966 | 0.135910 | 0.143847 |
| Operational BI mix (8) | 0.442154 | 0.098949 | 0.128492 | 0.108228 |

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
| SQL through Arrow | 12.109383 | 11.695604 | -0.413779 |
| Including session setup | 12.282579 | 11.869214 | -0.413365 |

**Retain** on the SQL-through-Arrow total.
