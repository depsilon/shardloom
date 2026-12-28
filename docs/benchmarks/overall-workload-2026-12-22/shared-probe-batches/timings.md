## ShardLoom by input on the same build

File preparation is separate. Only the full Parquet workflow determines retention.

| Clock in seconds, 111 calls | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014545 | 0.014557 | 0.014537 | 0.014659 |
| Context creation | 0.157536 | 0.156362 | 0.156189 | 0.158699 |
| Registration | 0.000904 | 0.000891 | 0.000883 | 0.000919 |
| Session setup | 0.172984 | 0.171810 | 0.171609 | 0.174277 |
| SQL declaration | 0.043112 | 0.044840 | 0.043424 | 0.043280 |
| Engine execution | 5.431443 | 8.399901 | 7.539717 | 4.971213 |
| Other work inside `collect()` | 0.084208 | 0.204731 | 0.074690 | 0.069135 |
| Public `collect()` | 5.515650 | 8.604632 | 7.614407 | 5.040349 |
| Arrow export | 0.280349 | 0.274475 | 0.275591 | 0.286447 |
| Execution through Arrow | 5.796000 | 8.879108 | 7.889999 | 5.326796 |
| **SQL through Arrow** | 5.839112 | 8.923948 | 7.933422 | 5.370076 |
| **With session setup** | 6.012096 | 9.095758 | 8.105031 | 5.544353 |

### Engine execution by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.078432 | 0.482605 | 0.320293 | 0.216488 |
| Filters | 10 | 0.140970 | 0.272964 | 0.171462 | 0.092986 |
| Grouping | 25 | 0.771143 | 1.185769 | 1.161840 | 0.774619 |
| Distinct | 5 | 0.058380 | 0.088250 | 0.061820 | 0.038545 |
| Top-K | 9 | 0.337486 | 0.583310 | 0.951929 | 0.451091 |
| Joins | 24 | 1.295489 | 2.335818 | 1.505167 | 1.172288 |
| Sets | 2 | 0.050023 | 0.056123 | 0.048170 | 0.029675 |
| Windows | 1 | 0.012145 | 0.042781 | 0.013691 | 0.014820 |
| Wide scans | 4 | 0.529853 | 0.000716 | 0.697142 | 0.348270 |
| TPC-H | 22 | 2.157523 | 3.351565 | 2.608203 | 1.832431 |

### SQL through Arrow by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.237756 | 0.655583 | 0.475304 | 0.379294 |
| Filters | 10 | 0.148554 | 0.287813 | 0.178215 | 0.099715 |
| Grouping | 25 | 0.842013 | 1.273440 | 1.232457 | 0.844422 |
| Distinct | 5 | 0.061904 | 0.095388 | 0.064875 | 0.041456 |
| Top-K | 9 | 0.345487 | 0.608185 | 0.958689 | 0.457066 |
| Joins | 24 | 1.314423 | 2.371153 | 1.522335 | 1.188699 |
| Sets | 2 | 0.051519 | 0.059049 | 0.049505 | 0.031520 |
| Windows | 1 | 0.012858 | 0.044232 | 0.014338 | 0.015466 |
| Wide scans | 4 | 0.585786 | 0.066892 | 0.750449 | 0.403624 |
| TPC-H | 22 | 2.238811 | 3.462213 | 2.687256 | 1.908813 |

## Matched answers on local inputs and saved competitors (109)

| Clock in seconds | ShardLoom Parquet | ShardLoom Direct Vortex | ShardLoom ORC | ShardLoom Arrow IPC | Polars Parquet | DuckDB Parquet | DataFusion Parquet |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Imports | 0.014545 | 0.014557 | 0.014537 | 0.014659 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.157536 | 0.156362 | 0.156189 | 0.158699 | 0.000368 | 0.052136 | 0.002136 |
| Registration | 0.000904 | 0.000891 | 0.000883 | 0.000919 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.172984 | 0.171810 | 0.171609 | 0.174277 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.038385 | 0.040080 | 0.038561 | 0.038534 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 5.044002 | 7.864681 | 7.066369 | 4.597353 | — | — | — |
| Other work inside `collect()` | 0.081150 | 0.199307 | 0.071752 | 0.066337 | — | — | — |
| Public `collect()` | 5.125152 | 8.063988 | 7.138122 | 4.663689 | 2.318495 | — | — |
| Arrow export | 0.231103 | 0.225632 | 0.228002 | 0.238849 | 0.214507 | — | — |
| Execution through Arrow | 5.356255 | 8.289620 | 7.366123 | 4.902539 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 5.394641 | 8.329700 | 7.404684 | 4.941073 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 5.567625 | 8.501510 | 7.576293 | 5.115350 | 2.863094 | 3.470457 | 3.330499 |

## Local Parquet timing on 109 common answers

| Clock in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014545 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.157536 | 0.000368 | 0.052136 | 0.002136 |
| Parquet registration | 0.000904 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.172984 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.038385 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 5.044002 | — | — | — |
| Other work inside `collect()` | 0.081150 | — | — | — |
| Public `collect()` | 5.125152 | 2.318495 | — | — |
| Arrow export | 0.231103 | 0.214507 | — | — |
| Execution through Arrow | 5.356255 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 5.394641 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 5.567625 | 2.863094 | 3.470457 | 3.330499 |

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
| Selective joins and late payloads | 11 | 1.314923 | 0.332927 | 0.981997 | 31.7% |
| Direct joins, outer joins and fanout | 22 | 1.021674 | 0.429731 | 0.591943 | 19.1% |
| Wide scans | 4 | 0.585786 | 0.204993 | 0.380793 | 12.3% |
| Repeated inputs and subqueries | 9 | 0.538723 | 0.192092 | 0.346631 | 11.2% |
| Grouping and DISTINCT | 30 | 0.928716 | 0.638792 | 0.289924 | 9.3% |
| Lookups and filters | 19 | 0.386310 | 0.158682 | 0.227628 | 7.3% |
| Decimal and conditional reductions | 2 | 0.208644 | 0.032820 | 0.175825 | 5.7% |
| Top-K | 9 | 0.345487 | 0.263112 | 0.082376 | 2.7% |
| Sets | 2 | 0.051519 | 0.036130 | 0.015389 | 0.5% |
| Windows | 1 | 0.012858 | 0.004359 | 0.008499 | 0.3% |
| **All common answers** | 109 | 5.394641 | 2.293637 | 3.101004 | 100.0% |

## ShardLoom query time by family

Each statement appears once. Engine time covers prepared query execution, including
input reads, decoding, operators, output construction, validation and certification.
A join in a TPC-H statement stays in TPC-H. The rows group whole queries.
Share uses the common cohort’s total engine time. The four time components
add to SQL through Arrow before rounding. Session setup is separate.

| Query family | Cases | Engine share | SQL declaration, s | Engine, s | Other collect, s | Arrow, s | SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| TPC-H | 21 | 35.75% | 0.003959 | 1.803153 | 0.019168 | 0.001832 | 1.828113 |
| Joins | 24 | 25.68% | 0.003288 | 1.295489 | 0.014152 | 0.001495 | 1.314423 |
| Grouping | 24 | 14.63% | 0.007899 | 0.738071 | 0.014766 | 0.047505 | 0.808241 |
| Wide scans | 4 | 10.50% | 0.005049 | 0.529853 | 0.005506 | 0.045378 | 0.585786 |
| Top-K | 9 | 6.69% | 0.001107 | 0.337486 | 0.006155 | 0.000740 | 0.345487 |
| Filters | 10 | 2.79% | 0.001489 | 0.140970 | 0.005476 | 0.000618 | 0.148554 |
| Lookups | 9 | 1.55% | 0.014557 | 0.078432 | 0.011704 | 0.133064 | 0.237756 |
| Distinct | 5 | 1.16% | 0.000627 | 0.058380 | 0.002589 | 0.000307 | 0.061904 |
| Sets | 2 | 0.99% | 0.000273 | 0.050023 | 0.001110 | 0.000114 | 0.051519 |
| Windows | 1 | 0.24% | 0.000138 | 0.012145 | 0.000525 | 0.000051 | 0.012858 |
| **All common answers** | 109 | 100.00% | 0.038385 | 5.044002 | 0.081150 | 0.231103 | 5.394641 |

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
| Standard (80) | 3.221547 | 1.686237 | 2.184582 | 1.813931 |
| TPC-H (21) | 1.828113 | 0.552114 | 0.697298 | 0.739641 |
| Constrained (8) | 0.344981 | 0.302932 | 0.346990 | 0.393777 |

## Query families on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H (21) | 1.828113 | 0.552114 | 0.697298 | 0.739641 |
| Joins (24) | 1.314423 | 0.488573 | 0.541368 | 0.469454 |
| Grouping (24) | 0.808241 | 0.628147 | 0.714763 | 0.756354 |
| Wide scans (4) | 0.585786 | 0.245560 | 0.386887 | 0.254965 |
| Top-K (9) | 0.345487 | 0.259313 | 0.410632 | 0.390498 |
| Lookups (9) | 0.237756 | 0.194148 | 0.226643 | 0.143170 |
| Filters (10) | 0.148554 | 0.065741 | 0.089436 | 0.086885 |
| Distinct (5) | 0.061904 | 0.062900 | 0.094539 | 0.057761 |
| Sets (2) | 0.051519 | 0.040427 | 0.061786 | 0.039111 |
| Windows (1) | 0.012858 | 0.004359 | 0.005518 | 0.009512 |

## Original categories on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H query workload (21) | 1.828113 | 0.552114 | 0.697298 | 0.739641 |
| Join scale & fanout (16) | 1.020912 | 0.349980 | 0.400698 | 0.338066 |
| Distribution sensitivity (33) | 0.959383 | 0.697738 | 0.805437 | 0.632589 |
| Projection & width (12) | 0.763011 | 0.436603 | 0.714045 | 0.591200 |
| Constrained memory (8) | 0.344981 | 0.302932 | 0.346990 | 0.393777 |
| Event analytics mix (11) | 0.257817 | 0.102966 | 0.135910 | 0.143847 |
| Operational BI mix (8) | 0.220424 | 0.098949 | 0.128492 | 0.108228 |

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
| SQL through Arrow | 5.798531 | 5.839112 | 0.040580 |
| Including session setup | 5.970058 | 6.012096 | 0.042038 |

**Drop** on the SQL-through-Arrow total.
