## ShardLoom by input on the same build

File preparation is separate. Only the full Parquet workflow determines retention.

| Clock in seconds, 111 calls | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014530 | 0.014699 | 0.014469 | 0.014770 |
| Context creation | 0.155977 | 0.161604 | 0.155489 | 0.158334 |
| Registration | 0.000902 | 0.000916 | 0.000897 | 0.000918 |
| Session setup | 0.171409 | 0.177219 | 0.170855 | 0.174022 |
| SQL declaration | 0.043420 | 0.045765 | 0.043604 | 0.043986 |
| Engine execution | 14.044489 | 20.380014 | 18.038175 | 12.914304 |
| Other work inside `collect()` | 0.078729 | 0.198182 | 0.069908 | 0.063594 |
| Public `collect()` | 14.123218 | 20.578196 | 18.108083 | 12.977898 |
| Arrow export | 0.280238 | 0.290021 | 0.275920 | 0.278657 |
| Execution through Arrow | 14.403456 | 20.868217 | 18.384003 | 13.256555 |
| **SQL through Arrow** | 14.446875 | 20.913983 | 18.427607 | 13.300541 |
| **With session setup** | 14.618284 | 21.091202 | 18.598463 | 13.474564 |

### Engine execution by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.096857 | 0.544516 | 0.650788 | 0.251408 |
| Filters | 10 | 0.136029 | 0.241136 | 0.185745 | 0.088134 |
| Grouping | 25 | 1.321880 | 2.188590 | 1.814821 | 1.342011 |
| Distinct | 5 | 0.551009 | 0.191322 | 0.686568 | 0.540288 |
| Top-K | 9 | 1.108524 | 1.415654 | 1.813374 | 0.813890 |
| Joins | 24 | 1.349657 | 3.463249 | 1.924063 | 1.287802 |
| Sets | 2 | 0.349043 | 0.158619 | 0.346909 | 0.292008 |
| Windows | 1 | 0.038845 | 0.104422 | 0.041994 | 0.041676 |
| Wide scans | 4 | 0.607943 | 0.001064 | 0.792255 | 0.441601 |
| TPC-H | 22 | 8.484700 | 12.071442 | 9.781657 | 7.815487 |

### SQL through Arrow by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.251602 | 0.714333 | 0.804717 | 0.406996 |
| Filters | 10 | 0.143731 | 0.256251 | 0.192596 | 0.094887 |
| Grouping | 25 | 1.390910 | 2.280363 | 1.880181 | 1.407985 |
| Distinct | 5 | 0.554591 | 0.199385 | 0.689803 | 0.543392 |
| Top-K | 9 | 1.116479 | 1.439725 | 1.820225 | 0.820114 |
| Joins | 24 | 1.368819 | 3.501058 | 1.941983 | 1.304554 |
| Sets | 2 | 0.350549 | 0.161520 | 0.348324 | 0.293328 |
| Windows | 1 | 0.039580 | 0.105845 | 0.042651 | 0.042326 |
| Wide scans | 4 | 0.665681 | 0.066351 | 0.846535 | 0.495653 |
| TPC-H | 22 | 8.564933 | 12.189151 | 9.860592 | 7.891307 |

## Matched answers on local inputs and saved competitors (109)

| Clock in seconds | ShardLoom Parquet | ShardLoom Direct Vortex | ShardLoom ORC | ShardLoom Arrow IPC | Polars Parquet | DuckDB Parquet | DataFusion Parquet |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Imports | 0.014530 | 0.014699 | 0.014469 | 0.014770 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.155977 | 0.161604 | 0.155489 | 0.158334 | 0.000368 | 0.052136 | 0.002136 |
| Registration | 0.000902 | 0.000916 | 0.000897 | 0.000918 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.171409 | 0.177219 | 0.170855 | 0.174022 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.038561 | 0.040700 | 0.038782 | 0.038973 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 13.174963 | 19.322945 | 17.046913 | 12.031847 | — | — | — |
| Other work inside `collect()` | 0.076415 | 0.193668 | 0.067943 | 0.061681 | — | — | — |
| Public `collect()` | 13.251378 | 19.516613 | 17.114856 | 12.093529 | 2.318495 | — | — |
| Arrow export | 0.231823 | 0.233495 | 0.227546 | 0.231367 | 0.214507 | — | — |
| Execution through Arrow | 13.483201 | 19.750108 | 17.342402 | 12.324896 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 13.521763 | 19.790808 | 17.381184 | 12.363869 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 13.693172 | 19.968027 | 17.552040 | 12.537891 | 2.863094 | 3.470457 | 3.330499 |

## Local Parquet timing on 109 common answers

| Clock in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014530 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.155977 | 0.000368 | 0.052136 | 0.002136 |
| Parquet registration | 0.000902 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.171409 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.038561 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 13.174963 | — | — | — |
| Other work inside `collect()` | 0.076415 | — | — | — |
| Public `collect()` | 13.251378 | 2.318495 | — | — |
| Arrow export | 0.231823 | 0.214507 | — | — |
| Execution through Arrow | 13.483201 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 13.521763 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 13.693172 | 2.863094 | 3.470457 | 3.330499 |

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
| TPC-H | 21 | 58.06% | 0.004254 | 7.649730 | 0.019290 | 0.001833 | 7.675107 |
| Joins | 24 | 10.24% | 0.003376 | 1.349657 | 0.014301 | 0.001486 | 1.368819 |
| Grouping | 24 | 9.77% | 0.007779 | 1.287325 | 0.013734 | 0.046784 | 1.355623 |
| Top-K | 9 | 8.41% | 0.001136 | 1.108524 | 0.006084 | 0.000736 | 1.116479 |
| Wide scans | 4 | 4.61% | 0.005032 | 0.607943 | 0.004495 | 0.048212 | 0.665681 |
| Distinct | 5 | 4.18% | 0.000636 | 0.551009 | 0.002621 | 0.000324 | 0.554591 |
| Sets | 2 | 2.65% | 0.000277 | 0.349043 | 0.001105 | 0.000124 | 0.350549 |
| Filters | 10 | 1.03% | 0.001528 | 0.136029 | 0.005538 | 0.000635 | 0.143731 |
| Lookups | 9 | 0.74% | 0.014392 | 0.096857 | 0.008714 | 0.131639 | 0.251602 |
| Windows | 1 | 0.29% | 0.000151 | 0.038845 | 0.000533 | 0.000050 | 0.039580 |
| **All common answers** | 109 | 100.00% | 0.038561 | 13.174963 | 0.076415 | 0.231823 | 13.521763 |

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
| TPC-H (21) | 7.675107 | 0.552114 | 0.697298 | 0.739641 |
| Standard (80) | 5.201401 | 1.686237 | 2.184582 | 1.813931 |
| Constrained (8) | 0.645255 | 0.302932 | 0.346990 | 0.393777 |

## Query families on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H (21) | 7.675107 | 0.552114 | 0.697298 | 0.739641 |
| Joins (24) | 1.368819 | 0.488573 | 0.541368 | 0.469454 |
| Grouping (24) | 1.355623 | 0.628147 | 0.714763 | 0.756354 |
| Top-K (9) | 1.116479 | 0.259313 | 0.410632 | 0.390498 |
| Wide scans (4) | 0.665681 | 0.245560 | 0.386887 | 0.254965 |
| Distinct (5) | 0.554591 | 0.062900 | 0.094539 | 0.057761 |
| Sets (2) | 0.350549 | 0.040427 | 0.061786 | 0.039111 |
| Lookups (9) | 0.251602 | 0.194148 | 0.226643 | 0.143170 |
| Filters (10) | 0.143731 | 0.065741 | 0.089436 | 0.086885 |
| Windows (1) | 0.039580 | 0.004359 | 0.005518 | 0.009512 |

## Original categories on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H query workload (21) | 7.675107 | 0.552114 | 0.697298 | 0.739641 |
| Distribution sensitivity (33) | 1.687794 | 0.697738 | 0.805437 | 0.632589 |
| Projection & width (12) | 1.518530 | 0.436603 | 0.714045 | 0.591200 |
| Join scale & fanout (16) | 1.109833 | 0.349980 | 0.400698 | 0.338066 |
| Constrained memory (8) | 0.645255 | 0.302932 | 0.346990 | 0.393777 |
| Event analytics mix (11) | 0.446199 | 0.102966 | 0.135910 | 0.143847 |
| Operational BI mix (8) | 0.439045 | 0.098949 | 0.128492 | 0.108228 |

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
| SQL through Arrow | 14.542350 | 14.446875 | -0.095475 |
| Including session setup | 14.714995 | 14.618284 | -0.096711 |

**Retain** on the SQL-through-Arrow total.
