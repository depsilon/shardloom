## ShardLoom by input on the same build

File preparation is separate. Only the full Parquet workflow determines retention.

| Clock in seconds, 111 calls | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014637 | 0.014655 | 0.014715 | 0.015220 |
| Context creation | 0.157397 | 0.158174 | 0.157330 | 0.163306 |
| Registration | 0.000933 | 0.000949 | 0.000919 | 0.000908 |
| Session setup | 0.172967 | 0.173778 | 0.172965 | 0.179434 |
| SQL declaration | 0.044454 | 0.044070 | 0.042232 | 0.042709 |
| Engine execution | 9.862277 | 17.925641 | 14.139872 | 9.252788 |
| Other work inside `collect()` | 0.083888 | 0.196105 | 0.067765 | 0.064470 |
| Public `collect()` | 9.946165 | 18.121746 | 14.207638 | 9.317257 |
| Arrow export | 0.271690 | 0.275726 | 0.271138 | 0.285188 |
| Execution through Arrow | 10.217856 | 18.397472 | 14.478776 | 9.602445 |
| **SQL through Arrow** | 10.262310 | 18.441542 | 14.521008 | 9.645154 |
| **With session setup** | 10.435277 | 18.615320 | 14.693973 | 9.824588 |

### Engine execution by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.099655 | 0.552180 | 0.653748 | 0.275844 |
| Filters | 10 | 0.132308 | 0.240915 | 0.186403 | 0.086146 |
| Grouping | 25 | 1.170476 | 1.993434 | 1.631360 | 1.138382 |
| Distinct | 5 | 0.172348 | 0.182067 | 0.203002 | 0.154574 |
| Top-K | 9 | 0.564029 | 1.397648 | 1.814400 | 0.795524 |
| Joins | 24 | 1.343663 | 3.295709 | 1.829471 | 1.245626 |
| Sets | 2 | 0.147496 | 0.154605 | 0.141836 | 0.092056 |
| Windows | 1 | 0.041238 | 0.093821 | 0.040875 | 0.043831 |
| Wide scans | 4 | 0.599274 | 0.001072 | 0.766856 | 0.440786 |
| TPC-H | 22 | 5.591791 | 10.014190 | 6.871919 | 4.980017 |

### SQL through Arrow by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.257694 | 0.721530 | 0.806330 | 0.440562 |
| Filters | 10 | 0.139972 | 0.255848 | 0.192980 | 0.092614 |
| Grouping | 25 | 1.237514 | 2.080384 | 1.694912 | 1.201794 |
| Distinct | 5 | 0.175940 | 0.189415 | 0.206090 | 0.157554 |
| Top-K | 9 | 0.572044 | 1.421399 | 1.821016 | 0.801314 |
| Joins | 24 | 1.363217 | 3.331707 | 1.846134 | 1.261799 |
| Sets | 2 | 0.149019 | 0.157483 | 0.143144 | 0.093315 |
| Windows | 1 | 0.042018 | 0.095236 | 0.041518 | 0.044458 |
| Wide scans | 4 | 0.653910 | 0.066168 | 0.820331 | 0.494670 |
| TPC-H | 22 | 5.670982 | 10.122373 | 6.948553 | 5.057074 |

## Matched answers on local inputs and saved competitors (109)

| Clock in seconds | ShardLoom Parquet | ShardLoom Direct Vortex | ShardLoom ORC | ShardLoom Arrow IPC | Polars Parquet | DuckDB Parquet | DataFusion Parquet |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Imports | 0.014637 | 0.014655 | 0.014715 | 0.015220 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.157397 | 0.158174 | 0.157330 | 0.163306 | 0.000368 | 0.052136 | 0.002136 |
| Registration | 0.000933 | 0.000949 | 0.000919 | 0.000908 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.172967 | 0.173778 | 0.172965 | 0.179434 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.039611 | 0.039426 | 0.037500 | 0.037759 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 9.357439 | 17.314718 | 13.552050 | 8.738993 | — | — | — |
| Other work inside `collect()` | 0.081747 | 0.191791 | 0.065836 | 0.060434 | — | — | — |
| Public `collect()` | 9.439185 | 17.506509 | 13.617886 | 8.799426 | 2.318495 | — | — |
| Arrow export | 0.224285 | 0.228342 | 0.224579 | 0.238141 | 0.214507 | — | — |
| Execution through Arrow | 9.663470 | 17.734850 | 13.842465 | 9.037567 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 9.703081 | 17.774276 | 13.879964 | 9.075327 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 9.876048 | 17.948054 | 14.052930 | 9.254761 | 2.863094 | 3.470457 | 3.330499 |

## Local Parquet timing on 109 common answers

| Clock in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014637 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.157397 | 0.000368 | 0.052136 | 0.002136 |
| Parquet registration | 0.000933 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.172967 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.039611 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 9.357439 | — | — | — |
| Other work inside `collect()` | 0.081747 | — | — | — |
| Public `collect()` | 9.439185 | 2.318495 | — | — |
| Arrow export | 0.224285 | 0.214507 | — | — |
| Execution through Arrow | 9.663470 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 9.703081 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 9.876048 | 2.863094 | 3.470457 | 3.330499 |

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
| Selective joins and late payloads | 11 | 2.540181 | 0.332927 | 2.207254 | 29.8% |
| Repeated inputs and subqueries | 9 | 2.254733 | 0.192092 | 2.062641 | 27.8% |
| Direct joins, outer joins and fanout | 22 | 1.328256 | 0.429731 | 0.898525 | 12.1% |
| Grouping and DISTINCT | 30 | 1.463619 | 0.638792 | 0.824827 | 11.1% |
| Wide scans | 4 | 0.653910 | 0.204993 | 0.448917 | 6.1% |
| Top-K | 9 | 0.572044 | 0.263112 | 0.308933 | 4.2% |
| Decimal and conditional reductions | 2 | 0.301635 | 0.032820 | 0.268816 | 3.6% |
| Lookups and filters | 19 | 0.397666 | 0.158682 | 0.238984 | 3.2% |
| Sets | 2 | 0.149019 | 0.036130 | 0.112889 | 1.5% |
| Windows | 1 | 0.042018 | 0.004359 | 0.037659 | 0.5% |
| **All common answers** | 109 | 9.703081 | 2.293637 | 7.409444 | 100.0% |

## ShardLoom query time by family

Each statement appears once. Engine time covers prepared query execution, including
input reads, decoding, operators, output construction, validation and certification.
A join in a TPC-H statement stays in TPC-H. The rows group whole queries.
Share uses the common cohort’s total engine time. The four time components
add to SQL through Arrow before rounding. Session setup is separate.

| Query family | Cases | Engine share | SQL declaration, s | Engine, s | Other collect, s | Arrow, s | SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| TPC-H | 21 | 54.72% | 0.004263 | 5.120184 | 0.019367 | 0.001896 | 5.145711 |
| Joins | 24 | 14.36% | 0.003488 | 1.343663 | 0.014478 | 0.001587 | 1.363217 |
| Grouping | 24 | 12.15% | 0.007611 | 1.137244 | 0.013683 | 0.045018 | 1.203556 |
| Wide scans | 4 | 6.40% | 0.004985 | 0.599274 | 0.004411 | 0.045240 | 0.653910 |
| Top-K | 9 | 6.03% | 0.001138 | 0.564029 | 0.006104 | 0.000774 | 0.572044 |
| Distinct | 5 | 1.84% | 0.000671 | 0.172348 | 0.002612 | 0.000309 | 0.175940 |
| Sets | 2 | 1.58% | 0.000274 | 0.147496 | 0.001126 | 0.000123 | 0.149019 |
| Filters | 10 | 1.41% | 0.001538 | 0.132308 | 0.005492 | 0.000634 | 0.139972 |
| Lookups | 9 | 1.06% | 0.015484 | 0.099655 | 0.013904 | 0.128651 | 0.257694 |
| Windows | 1 | 0.44% | 0.000159 | 0.041238 | 0.000568 | 0.000053 | 0.042018 |
| **All common answers** | 109 | 100.00% | 0.039611 | 9.357439 | 0.081747 | 0.224285 | 9.703081 |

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
| TPC-H (21) | 5.145711 | 0.552114 | 0.697298 | 0.739641 |
| Standard (80) | 4.073207 | 1.686237 | 2.184582 | 1.813931 |
| Constrained (8) | 0.484163 | 0.302932 | 0.346990 | 0.393777 |

## Query families on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H (21) | 5.145711 | 0.552114 | 0.697298 | 0.739641 |
| Joins (24) | 1.363217 | 0.488573 | 0.541368 | 0.469454 |
| Grouping (24) | 1.203556 | 0.628147 | 0.714763 | 0.756354 |
| Wide scans (4) | 0.653910 | 0.245560 | 0.386887 | 0.254965 |
| Top-K (9) | 0.572044 | 0.259313 | 0.410632 | 0.390498 |
| Lookups (9) | 0.257694 | 0.194148 | 0.226643 | 0.143170 |
| Distinct (5) | 0.175940 | 0.062900 | 0.094539 | 0.057761 |
| Sets (2) | 0.149019 | 0.040427 | 0.061786 | 0.039111 |
| Filters (10) | 0.139972 | 0.065741 | 0.089436 | 0.086885 |
| Windows (1) | 0.042018 | 0.004359 | 0.005518 | 0.009512 |

## Original categories on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H query workload (21) | 5.145711 | 0.552114 | 0.697298 | 0.739641 |
| Distribution sensitivity (33) | 1.315272 | 0.697738 | 0.805437 | 0.632589 |
| Join scale & fanout (16) | 1.110503 | 0.349980 | 0.400698 | 0.338066 |
| Projection & width (12) | 0.966022 | 0.436603 | 0.714045 | 0.591200 |
| Constrained memory (8) | 0.484163 | 0.302932 | 0.346990 | 0.393777 |
| Event analytics mix (11) | 0.360481 | 0.102966 | 0.135910 | 0.143847 |
| Operational BI mix (8) | 0.320929 | 0.098949 | 0.128492 | 0.108228 |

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
| SQL through Arrow | 10.557342 | 10.262310 | -0.295032 |
| Including session setup | 10.736984 | 10.435277 | -0.301708 |

**Retain** on the SQL-through-Arrow total.
