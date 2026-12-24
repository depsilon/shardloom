## ShardLoom by input on the same build

File preparation is separate. Only the full Parquet workflow determines retention.

| Clock in seconds, 111 calls | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014727 | 0.014462 | 0.014460 | 0.014648 |
| Context creation | 0.158497 | 0.155984 | 0.156360 | 0.159319 |
| Registration | 0.000906 | 0.000894 | 0.000903 | 0.000917 |
| Session setup | 0.174129 | 0.171340 | 0.171722 | 0.174884 |
| SQL declaration | 0.042873 | 0.043590 | 0.042399 | 0.042679 |
| Engine execution | 10.257985 | 18.745346 | 15.083773 | 9.719901 |
| Other work inside `collect()` | 0.078109 | 0.194172 | 0.068756 | 0.062123 |
| Public `collect()` | 10.336094 | 18.939518 | 15.152528 | 9.782024 |
| Arrow export | 0.277213 | 0.276761 | 0.272013 | 0.282978 |
| Execution through Arrow | 10.613307 | 19.216279 | 15.424541 | 10.065002 |
| **SQL through Arrow** | 10.656180 | 19.259869 | 15.466940 | 10.107681 |
| **With session setup** | 10.830310 | 19.431209 | 15.638662 | 10.282565 |

### Engine execution by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.097456 | 0.552409 | 0.662752 | 0.264208 |
| Filters | 10 | 0.134365 | 0.241302 | 0.186429 | 0.088812 |
| Grouping | 25 | 1.190072 | 1.987298 | 1.654543 | 1.168007 |
| Distinct | 5 | 0.163887 | 0.183617 | 0.198259 | 0.148230 |
| Top-K | 9 | 0.560919 | 1.401879 | 1.805787 | 0.796715 |
| Joins | 24 | 1.330474 | 3.313219 | 1.929617 | 1.280032 |
| Sets | 2 | 0.139730 | 0.154548 | 0.138060 | 0.092229 |
| Windows | 1 | 0.039736 | 0.094228 | 0.040338 | 0.043774 |
| Wide scans | 4 | 0.599787 | 0.001030 | 0.789486 | 0.448710 |
| TPC-H | 22 | 6.001558 | 10.815816 | 7.678503 | 5.389186 |

### SQL through Arrow by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.250858 | 0.721348 | 0.812962 | 0.421231 |
| Filters | 10 | 0.142008 | 0.256095 | 0.193142 | 0.095419 |
| Grouping | 25 | 1.257328 | 2.072910 | 1.719447 | 1.232634 |
| Distinct | 5 | 0.167409 | 0.191018 | 0.201378 | 0.151278 |
| Top-K | 9 | 0.568824 | 1.425554 | 1.812559 | 0.802626 |
| Joins | 24 | 1.349614 | 3.349442 | 1.947160 | 1.296349 |
| Sets | 2 | 0.141230 | 0.157376 | 0.139401 | 0.093486 |
| Windows | 1 | 0.040465 | 0.095646 | 0.040985 | 0.044438 |
| Wide scans | 4 | 0.653612 | 0.065756 | 0.844219 | 0.502320 |
| TPC-H | 22 | 6.084832 | 10.924725 | 7.755688 | 5.467899 |

## Matched answers on local inputs and saved competitors (109)

| Clock in seconds | ShardLoom Parquet | ShardLoom Direct Vortex | ShardLoom ORC | ShardLoom Arrow IPC | Polars Parquet | DuckDB Parquet | DataFusion Parquet |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Imports | 0.014727 | 0.014462 | 0.014460 | 0.014648 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.158497 | 0.155984 | 0.156360 | 0.159319 | 0.000368 | 0.052136 | 0.002136 |
| Registration | 0.000906 | 0.000894 | 0.000903 | 0.000917 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.174129 | 0.171340 | 0.171722 | 0.174884 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.037927 | 0.038953 | 0.037756 | 0.037757 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 9.633002 | 17.997652 | 14.338481 | 9.077838 | — | — | — |
| Other work inside `collect()` | 0.075993 | 0.189970 | 0.066864 | 0.060275 | — | — | — |
| Public `collect()` | 9.708995 | 18.187622 | 14.405345 | 9.138112 | 2.318495 | — | — |
| Arrow export | 0.225509 | 0.228028 | 0.225019 | 0.232169 | 0.214507 | — | — |
| Execution through Arrow | 9.934504 | 18.415649 | 14.630364 | 9.370281 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 9.972430 | 18.454603 | 14.668121 | 9.408038 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 10.146560 | 18.625943 | 14.839843 | 9.582922 | 2.863094 | 3.470457 | 3.330499 |

## Local Parquet timing on 109 common answers

| Clock in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014727 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.158497 | 0.000368 | 0.052136 | 0.002136 |
| Parquet registration | 0.000906 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.174129 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.037927 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 9.633002 | — | — | — |
| Other work inside `collect()` | 0.075993 | — | — | — |
| Public `collect()` | 9.708995 | 2.318495 | — | — |
| Arrow export | 0.225509 | 0.214507 | — | — |
| Execution through Arrow | 9.934504 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 9.972430 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 10.146560 | 2.863094 | 3.470457 | 3.330499 |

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
| Repeated inputs and subqueries | 9 | 2.541370 | 0.192092 | 2.349278 | 30.6% |
| Selective joins and late payloads | 11 | 2.553563 | 0.332927 | 2.220637 | 28.9% |
| Direct joins, outer joins and fanout | 22 | 1.306021 | 0.429731 | 0.876290 | 11.4% |
| Grouping and DISTINCT | 30 | 1.471458 | 0.638792 | 0.832666 | 10.8% |
| Wide scans | 4 | 0.653612 | 0.204993 | 0.448619 | 5.8% |
| Top-K | 9 | 0.568824 | 0.263112 | 0.305712 | 4.0% |
| Decimal and conditional reductions | 2 | 0.303022 | 0.032820 | 0.270202 | 3.5% |
| Lookups and filters | 19 | 0.392866 | 0.158682 | 0.234184 | 3.0% |
| Sets | 2 | 0.141230 | 0.036130 | 0.105099 | 1.4% |
| Windows | 1 | 0.040465 | 0.004359 | 0.036106 | 0.5% |
| **All common answers** | 109 | 9.972430 | 2.293637 | 7.678793 | 100.0% |

## ShardLoom query time by family

Each statement appears once. Engine time covers prepared query execution, including
input reads, decoding, operators, output construction, validation and certification.
A join in a TPC-H statement stays in TPC-H. The rows group whole queries.
Share uses the common cohort’s total engine time. The four time components
add to SQL through Arrow before rounding. Session setup is separate.

| Query family | Cases | Engine share | SQL declaration, s | Engine, s | Other collect, s | Arrow, s | SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| TPC-H | 21 | 56.19% | 0.004134 | 5.412981 | 0.019248 | 0.001818 | 5.438181 |
| Joins | 24 | 13.81% | 0.003296 | 1.330474 | 0.014302 | 0.001542 | 1.349614 |
| Grouping | 24 | 11.98% | 0.007514 | 1.153668 | 0.013517 | 0.045531 | 1.220229 |
| Wide scans | 4 | 6.23% | 0.005230 | 0.599787 | 0.004436 | 0.044159 | 0.653612 |
| Top-K | 9 | 5.82% | 0.001103 | 0.560919 | 0.006084 | 0.000718 | 0.568824 |
| Distinct | 5 | 1.70% | 0.000625 | 0.163887 | 0.002593 | 0.000304 | 0.167409 |
| Sets | 2 | 1.45% | 0.000262 | 0.139730 | 0.001111 | 0.000127 | 0.141230 |
| Filters | 10 | 1.39% | 0.001482 | 0.134365 | 0.005527 | 0.000634 | 0.142008 |
| Lookups | 9 | 1.01% | 0.014143 | 0.097456 | 0.008639 | 0.130620 | 0.250858 |
| Windows | 1 | 0.41% | 0.000138 | 0.039736 | 0.000535 | 0.000056 | 0.040465 |
| **All common answers** | 109 | 100.00% | 0.037927 | 9.633002 | 0.075993 | 0.225509 | 9.972430 |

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
| TPC-H (21) | 5.438181 | 0.552114 | 0.697298 | 0.739641 |
| Standard (80) | 4.045944 | 1.686237 | 2.184582 | 1.813931 |
| Constrained (8) | 0.488306 | 0.302932 | 0.346990 | 0.393777 |

## Query families on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H (21) | 5.438181 | 0.552114 | 0.697298 | 0.739641 |
| Joins (24) | 1.349614 | 0.488573 | 0.541368 | 0.469454 |
| Grouping (24) | 1.220229 | 0.628147 | 0.714763 | 0.756354 |
| Wide scans (4) | 0.653612 | 0.245560 | 0.386887 | 0.254965 |
| Top-K (9) | 0.568824 | 0.259313 | 0.410632 | 0.390498 |
| Lookups (9) | 0.250858 | 0.194148 | 0.226643 | 0.143170 |
| Distinct (5) | 0.167409 | 0.062900 | 0.094539 | 0.057761 |
| Filters (10) | 0.142008 | 0.065741 | 0.089436 | 0.086885 |
| Sets (2) | 0.141230 | 0.040427 | 0.061786 | 0.039111 |
| Windows (1) | 0.040465 | 0.004359 | 0.005518 | 0.009512 |

## Original categories on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H query workload (21) | 5.438181 | 0.552114 | 0.697298 | 0.739641 |
| Distribution sensitivity (33) | 1.311992 | 0.697738 | 0.805437 | 0.632589 |
| Join scale & fanout (16) | 1.093463 | 0.349980 | 0.400698 | 0.338066 |
| Projection & width (12) | 0.960540 | 0.436603 | 0.714045 | 0.591200 |
| Constrained memory (8) | 0.488306 | 0.302932 | 0.346990 | 0.393777 |
| Event analytics mix (11) | 0.362895 | 0.102966 | 0.135910 | 0.143847 |
| Operational BI mix (8) | 0.317054 | 0.098949 | 0.128492 | 0.108228 |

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
| SQL through Arrow | 10.880347 | 10.656180 | -0.224167 |
| Including session setup | 11.055108 | 10.830310 | -0.224798 |

**Retain** on the SQL-through-Arrow total.
