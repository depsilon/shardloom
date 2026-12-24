## ShardLoom by input on the same build

File preparation is separate. Only the full Parquet workflow determines retention.

| Clock in seconds, 111 calls | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014626 | 0.014745 | 0.014598 | 0.014826 |
| Context creation | 0.157738 | 0.156018 | 0.155968 | 0.158172 |
| Registration | 0.000916 | 0.000891 | 0.000897 | 0.000907 |
| Session setup | 0.173280 | 0.171654 | 0.171463 | 0.173904 |
| SQL declaration | 0.043004 | 0.043704 | 0.041786 | 0.042623 |
| Engine execution | 13.138313 | 19.651219 | 16.928038 | 11.962705 |
| Other work inside `collect()` | 0.077771 | 0.193406 | 0.067222 | 0.061839 |
| Public `collect()` | 13.216083 | 19.844625 | 16.995260 | 12.024544 |
| Arrow export | 0.277024 | 0.271516 | 0.269888 | 0.274506 |
| Execution through Arrow | 13.493107 | 20.116141 | 17.265148 | 12.299049 |
| **SQL through Arrow** | 13.536111 | 20.159845 | 17.306934 | 12.341673 |
| **With session setup** | 13.709391 | 20.331499 | 17.478397 | 12.515577 |

### Engine execution by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.098791 | 0.550212 | 0.652902 | 0.249624 |
| Filters | 10 | 0.135208 | 0.246660 | 0.186040 | 0.087083 |
| Grouping | 25 | 1.324680 | 2.134631 | 1.809002 | 1.315098 |
| Distinct | 5 | 0.163210 | 0.188465 | 0.200068 | 0.148451 |
| Top-K | 9 | 1.114478 | 1.406138 | 1.804772 | 0.811181 |
| Joins | 24 | 1.337878 | 3.336833 | 1.856172 | 1.252038 |
| Sets | 2 | 0.355108 | 0.155027 | 0.340436 | 0.283545 |
| Windows | 1 | 0.039637 | 0.093766 | 0.040453 | 0.043312 |
| Wide scans | 4 | 0.603433 | 0.001043 | 0.784102 | 0.426538 |
| TPC-H | 22 | 7.965891 | 11.538444 | 9.254090 | 7.345835 |

### SQL through Arrow by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.252406 | 0.715285 | 0.801711 | 0.398212 |
| Filters | 10 | 0.142633 | 0.261438 | 0.192574 | 0.093575 |
| Grouping | 25 | 1.393115 | 2.218974 | 1.872858 | 1.378998 |
| Distinct | 5 | 0.166663 | 0.195979 | 0.203077 | 0.151448 |
| Top-K | 9 | 1.122264 | 1.429387 | 1.811351 | 0.817201 |
| Joins | 24 | 1.356911 | 3.372792 | 1.872721 | 1.268361 |
| Sets | 2 | 0.356557 | 0.157800 | 0.341805 | 0.284840 |
| Windows | 1 | 0.040357 | 0.095158 | 0.041082 | 0.043963 |
| Wide scans | 4 | 0.658738 | 0.064588 | 0.837765 | 0.479471 |
| TPC-H | 22 | 8.046467 | 11.648443 | 9.331990 | 7.425605 |

## Matched answers on local inputs and saved competitors (109)

| Clock in seconds | ShardLoom Parquet | ShardLoom Direct Vortex | ShardLoom ORC | ShardLoom Arrow IPC | Polars Parquet | DuckDB Parquet | DataFusion Parquet |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Imports | 0.014626 | 0.014745 | 0.014598 | 0.014826 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.157738 | 0.156018 | 0.155968 | 0.158172 | 0.000368 | 0.052136 | 0.002136 |
| Registration | 0.000916 | 0.000891 | 0.000897 | 0.000907 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.173280 | 0.171654 | 0.171463 | 0.173904 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.038052 | 0.039052 | 0.037231 | 0.037631 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 12.530611 | 18.920592 | 16.218948 | 11.339928 | — | — | — |
| Other work inside `collect()` | 0.075637 | 0.189154 | 0.065334 | 0.060002 | — | — | — |
| Public `collect()` | 12.606248 | 19.109746 | 16.284282 | 11.399930 | 2.318495 | — | — |
| Arrow export | 0.227840 | 0.222148 | 0.221942 | 0.222903 | 0.214507 | — | — |
| Execution through Arrow | 12.834088 | 19.331893 | 16.506224 | 11.622833 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 12.872140 | 19.370946 | 16.543455 | 11.660464 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 13.045420 | 19.542600 | 16.714918 | 11.834368 | 2.863094 | 3.470457 | 3.330499 |

## Local Parquet timing on 109 common answers

| Clock in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014626 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.157738 | 0.000368 | 0.052136 | 0.002136 |
| Parquet registration | 0.000916 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.173280 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.038052 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 12.530611 | — | — | — |
| Other work inside `collect()` | 0.075637 | — | — | — |
| Public `collect()` | 12.606248 | 2.318495 | — | — |
| Arrow export | 0.227840 | 0.214507 | — | — |
| Execution through Arrow | 12.834088 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 12.872140 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 13.045420 | 2.863094 | 3.470457 | 3.330499 |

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
| TPC-H | 21 | 58.99% | 0.004149 | 7.391980 | 0.019071 | 0.001816 | 7.417016 |
| Joins | 24 | 10.68% | 0.003288 | 1.337878 | 0.014230 | 0.001514 | 1.356911 |
| Grouping | 24 | 10.30% | 0.007706 | 1.290889 | 0.013572 | 0.046428 | 1.358595 |
| Top-K | 9 | 8.89% | 0.001069 | 1.114478 | 0.005994 | 0.000723 | 1.122264 |
| Wide scans | 4 | 4.82% | 0.005041 | 0.603433 | 0.004401 | 0.045863 | 0.658738 |
| Sets | 2 | 2.83% | 0.000255 | 0.355108 | 0.001071 | 0.000123 | 0.356557 |
| Distinct | 5 | 1.30% | 0.000598 | 0.163210 | 0.002539 | 0.000317 | 0.166663 |
| Filters | 10 | 1.08% | 0.001439 | 0.135208 | 0.005385 | 0.000601 | 0.142633 |
| Lookups | 9 | 0.79% | 0.014370 | 0.098791 | 0.008845 | 0.130400 | 0.252406 |
| Windows | 1 | 0.32% | 0.000137 | 0.039637 | 0.000530 | 0.000054 | 0.040357 |
| **All common answers** | 109 | 100.00% | 0.038052 | 12.530611 | 0.075637 | 0.227840 | 12.872140 |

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
| TPC-H (21) | 7.417016 | 0.552114 | 0.697298 | 0.739641 |
| Standard (80) | 4.929370 | 1.686237 | 2.184582 | 1.813931 |
| Constrained (8) | 0.525754 | 0.302932 | 0.346990 | 0.393777 |

## Query families on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H (21) | 7.417016 | 0.552114 | 0.697298 | 0.739641 |
| Grouping (24) | 1.358595 | 0.628147 | 0.714763 | 0.756354 |
| Joins (24) | 1.356911 | 0.488573 | 0.541368 | 0.469454 |
| Top-K (9) | 1.122264 | 0.259313 | 0.410632 | 0.390498 |
| Wide scans (4) | 0.658738 | 0.245560 | 0.386887 | 0.254965 |
| Sets (2) | 0.356557 | 0.040427 | 0.061786 | 0.039111 |
| Lookups (9) | 0.252406 | 0.194148 | 0.226643 | 0.143170 |
| Distinct (5) | 0.166663 | 0.062900 | 0.094539 | 0.057761 |
| Filters (10) | 0.142633 | 0.065741 | 0.089436 | 0.086885 |
| Windows (1) | 0.040357 | 0.004359 | 0.005518 | 0.009512 |

## Original categories on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H query workload (21) | 7.417016 | 0.552114 | 0.697298 | 0.739641 |
| Projection & width (12) | 1.519620 | 0.436603 | 0.714045 | 0.591200 |
| Distribution sensitivity (33) | 1.424230 | 0.697738 | 0.805437 | 0.632589 |
| Join scale & fanout (16) | 1.097400 | 0.349980 | 0.400698 | 0.338066 |
| Constrained memory (8) | 0.525754 | 0.302932 | 0.346990 | 0.393777 |
| Operational BI mix (8) | 0.444147 | 0.098949 | 0.128492 | 0.108228 |
| Event analytics mix (11) | 0.443973 | 0.102966 | 0.135910 | 0.143847 |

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
| SQL through Arrow | 13.865002 | 13.536111 | -0.328891 |
| Including session setup | 14.037781 | 13.709391 | -0.328390 |

**Retain** on the SQL-through-Arrow total.
