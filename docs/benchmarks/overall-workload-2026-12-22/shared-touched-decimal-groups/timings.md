## ShardLoom by input on the same build

File preparation is separate. Only the full Parquet workflow determines retention.

| Clock in seconds, 111 calls | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014697 | 0.014560 | 0.014624 | 0.014619 |
| Context creation | 0.156827 | 0.157006 | 0.157412 | 0.156872 |
| Registration | 0.000893 | 0.000903 | 0.000906 | 0.000899 |
| Session setup | 0.172418 | 0.172469 | 0.172942 | 0.172391 |
| SQL declaration | 0.043341 | 0.045690 | 0.043135 | 0.043353 |
| Engine execution | 3.994989 | 6.881152 | 5.408533 | 3.482829 |
| Other work inside `collect()` | 0.085069 | 0.208698 | 0.075457 | 0.069710 |
| Public `collect()` | 4.080058 | 7.089851 | 5.483990 | 3.552539 |
| Arrow export | 0.273765 | 0.274549 | 0.275184 | 0.284819 |
| Execution through Arrow | 4.353823 | 7.364400 | 5.759175 | 3.837358 |
| **SQL through Arrow** | 4.397163 | 7.410089 | 5.802310 | 3.880711 |
| **With session setup** | 4.569581 | 7.582558 | 5.975252 | 4.053102 |

### Engine execution by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.079327 | 0.485796 | 0.320386 | 0.221265 |
| Filters | 10 | 0.131600 | 0.262881 | 0.160142 | 0.084196 |
| Grouping | 25 | 0.734502 | 1.161235 | 1.036001 | 0.690043 |
| Distinct | 5 | 0.059618 | 0.088614 | 0.061748 | 0.039185 |
| Top-K | 9 | 0.318425 | 0.579411 | 0.810794 | 0.313176 |
| Joins | 24 | 0.790084 | 1.551778 | 0.951875 | 0.724294 |
| Sets | 2 | 0.050853 | 0.057637 | 0.048285 | 0.028782 |
| Windows | 1 | 0.011833 | 0.043068 | 0.013647 | 0.014559 |
| Wide scans | 4 | 0.302855 | 0.000720 | 0.000419 | 0.142484 |
| TPC-H | 22 | 1.515892 | 2.650012 | 2.005236 | 1.224844 |

### SQL through Arrow by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.237520 | 0.657624 | 0.477986 | 0.385068 |
| Filters | 10 | 0.139310 | 0.277909 | 0.166966 | 0.090712 |
| Grouping | 25 | 0.803406 | 1.249321 | 1.103534 | 0.760283 |
| Distinct | 5 | 0.063063 | 0.095910 | 0.064845 | 0.042167 |
| Top-K | 9 | 0.326526 | 0.604986 | 0.817721 | 0.319262 |
| Joins | 24 | 0.809504 | 1.588486 | 0.969298 | 0.741057 |
| Sets | 2 | 0.052348 | 0.060779 | 0.049678 | 0.030682 |
| Windows | 1 | 0.012535 | 0.044515 | 0.014297 | 0.015178 |
| Wide scans | 4 | 0.357062 | 0.070661 | 0.054446 | 0.194540 |
| TPC-H | 22 | 1.595889 | 2.759898 | 2.083538 | 1.301762 |

## Matched answers on local inputs and saved competitors (109)

| Clock in seconds | ShardLoom Parquet | ShardLoom Direct Vortex | ShardLoom ORC | ShardLoom Arrow IPC | Polars Parquet | DuckDB Parquet | DataFusion Parquet |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Imports | 0.014697 | 0.014560 | 0.014624 | 0.014619 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.156827 | 0.157006 | 0.157412 | 0.156872 | 0.000368 | 0.052136 | 0.002136 |
| Registration | 0.000893 | 0.000903 | 0.000906 | 0.000899 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.172418 | 0.172469 | 0.172942 | 0.172391 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.038566 | 0.040713 | 0.038256 | 0.038567 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 3.787885 | 6.578006 | 5.131496 | 3.290792 | — | — | — |
| Other work inside `collect()` | 0.082005 | 0.203147 | 0.072496 | 0.066882 | — | — | — |
| Public `collect()` | 3.869889 | 6.781153 | 5.203992 | 3.357675 | 2.318495 | — | — |
| Arrow export | 0.226257 | 0.227587 | 0.228426 | 0.237350 | 0.214507 | — | — |
| Execution through Arrow | 4.096146 | 7.008740 | 5.432418 | 3.595025 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 4.134712 | 7.049453 | 5.470674 | 3.633592 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 4.307129 | 7.221922 | 5.643616 | 3.805983 | 2.863094 | 3.470457 | 3.330499 |

## Local Parquet timing on 109 common answers

| Clock in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014697 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.156827 | 0.000368 | 0.052136 | 0.002136 |
| Parquet registration | 0.000893 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.172418 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.038566 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 3.787885 | — | — | — |
| Other work inside `collect()` | 0.082005 | — | — | — |
| Public `collect()` | 3.869889 | 2.318495 | — | — |
| Arrow export | 0.226257 | 0.214507 | — | — |
| Execution through Arrow | 4.096146 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 4.134712 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 4.307129 | 2.863094 | 3.470457 | 3.330499 |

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
| Selective joins and late payloads | 11 | 0.820685 | 0.332927 | 0.487759 | 26.5% |
| Direct joins, outer joins and fanout | 22 | 0.738549 | 0.429731 | 0.308818 | 16.8% |
| Repeated inputs and subqueries | 9 | 0.446309 | 0.192092 | 0.254217 | 13.8% |
| Grouping and DISTINCT | 30 | 0.879641 | 0.638792 | 0.240849 | 13.1% |
| Lookups and filters | 19 | 0.376830 | 0.158682 | 0.218148 | 11.8% |
| Wide scans | 4 | 0.357062 | 0.204993 | 0.152069 | 8.3% |
| Decimal and conditional reductions | 2 | 0.124226 | 0.032820 | 0.091406 | 5.0% |
| Top-K | 9 | 0.326526 | 0.263112 | 0.063415 | 3.4% |
| Sets | 2 | 0.052348 | 0.036130 | 0.016218 | 0.9% |
| Windows | 1 | 0.012535 | 0.004359 | 0.008176 | 0.4% |
| **All common answers** | 109 | 4.134712 | 2.293637 | 1.841074 | 100.0% |

## ShardLoom query time by family

Each statement appears once. Engine time covers prepared query execution, including
input reads, decoding, operators, output construction, validation and certification.
A join in a TPC-H statement stays in TPC-H. The rows group whole queries.
Share uses the common cohort’s total engine time. The four time components
add to SQL through Arrow before rounding. Session setup is separate.

| Query family | Cases | Engine share | SQL declaration, s | Engine, s | Other collect, s | Arrow, s | SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| TPC-H | 21 | 35.45% | 0.003995 | 1.342982 | 0.019542 | 0.001836 | 1.368356 |
| Joins | 24 | 20.86% | 0.003418 | 0.790084 | 0.014483 | 0.001518 | 0.809504 |
| Grouping | 24 | 18.49% | 0.007781 | 0.700307 | 0.014766 | 0.045634 | 0.768488 |
| Top-K | 9 | 8.41% | 0.001115 | 0.318425 | 0.006227 | 0.000760 | 0.326526 |
| Wide scans | 4 | 8.00% | 0.005210 | 0.302855 | 0.005484 | 0.043513 | 0.357062 |
| Filters | 10 | 3.47% | 0.001509 | 0.131600 | 0.005575 | 0.000627 | 0.139310 |
| Lookups | 9 | 2.09% | 0.014520 | 0.079327 | 0.011762 | 0.131911 | 0.237520 |
| Distinct | 5 | 1.57% | 0.000615 | 0.059618 | 0.002545 | 0.000285 | 0.063063 |
| Sets | 2 | 1.34% | 0.000268 | 0.050853 | 0.001105 | 0.000122 | 0.052348 |
| Windows | 1 | 0.31% | 0.000136 | 0.011833 | 0.000515 | 0.000051 | 0.012535 |
| **All common answers** | 109 | 100.00% | 0.038566 | 3.787885 | 0.082005 | 0.226257 | 4.134712 |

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
| Standard (80) | 2.444130 | 1.686237 | 2.184582 | 1.813931 |
| TPC-H (21) | 1.368356 | 0.552114 | 0.697298 | 0.739641 |
| Constrained (8) | 0.322226 | 0.302932 | 0.346990 | 0.393777 |

## Query families on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H (21) | 1.368356 | 0.552114 | 0.697298 | 0.739641 |
| Joins (24) | 0.809504 | 0.488573 | 0.541368 | 0.469454 |
| Grouping (24) | 0.768488 | 0.628147 | 0.714763 | 0.756354 |
| Wide scans (4) | 0.357062 | 0.245560 | 0.386887 | 0.254965 |
| Top-K (9) | 0.326526 | 0.259313 | 0.410632 | 0.390498 |
| Lookups (9) | 0.237520 | 0.194148 | 0.226643 | 0.143170 |
| Filters (10) | 0.139310 | 0.065741 | 0.089436 | 0.086885 |
| Distinct (5) | 0.063063 | 0.062900 | 0.094539 | 0.057761 |
| Sets (2) | 0.052348 | 0.040427 | 0.061786 | 0.039111 |
| Windows (1) | 0.012535 | 0.004359 | 0.005518 | 0.009512 |

## Original categories on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H query workload (21) | 1.368356 | 0.552114 | 0.697298 | 0.739641 |
| Distribution sensitivity (33) | 0.859659 | 0.697738 | 0.805437 | 0.632589 |
| Join scale & fanout (16) | 0.579541 | 0.349980 | 0.400698 | 0.338066 |
| Projection & width (12) | 0.526182 | 0.436603 | 0.714045 | 0.591200 |
| Constrained memory (8) | 0.322226 | 0.302932 | 0.346990 | 0.393777 |
| Event analytics mix (11) | 0.265058 | 0.102966 | 0.135910 | 0.143847 |
| Operational BI mix (8) | 0.213690 | 0.098949 | 0.128492 | 0.108228 |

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
| SQL through Arrow | 4.341663 | 4.397163 | 0.055501 |
| Including session setup | 4.511398 | 4.569581 | 0.058183 |

**Drop** on the SQL-through-Arrow total.
