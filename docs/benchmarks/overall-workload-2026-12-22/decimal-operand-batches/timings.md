## ShardLoom by input on the same build

File preparation is separate. Only the full Parquet workflow determines retention.

| Clock in seconds, 111 calls | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014804 | 0.014786 | 0.014925 | 0.014963 |
| Context creation | 0.158963 | 0.155349 | 0.158036 | 0.159146 |
| Registration | 0.000913 | 0.000890 | 0.000913 | 0.000917 |
| Session setup | 0.174680 | 0.171025 | 0.173874 | 0.175027 |
| SQL declaration | 0.042944 | 0.043563 | 0.042456 | 0.042495 |
| Engine execution | 13.493782 | 19.789812 | 17.712948 | 12.306752 |
| Other work inside `collect()` | 0.078962 | 0.194519 | 0.068708 | 0.062438 |
| Public `collect()` | 13.572744 | 19.984332 | 17.781656 | 12.369190 |
| Arrow export | 0.278885 | 0.272546 | 0.280446 | 0.274594 |
| Execution through Arrow | 13.851629 | 20.256877 | 18.062102 | 12.643784 |
| **SQL through Arrow** | 13.894573 | 20.300440 | 18.104558 | 12.686279 |
| **With session setup** | 14.069253 | 20.471465 | 18.278432 | 12.861306 |

### Engine execution by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.099281 | 0.556075 | 0.670153 | 0.245769 |
| Filters | 10 | 0.133285 | 0.244100 | 0.186781 | 0.086697 |
| Grouping | 25 | 1.314136 | 2.127772 | 1.815522 | 1.318506 |
| Distinct | 5 | 0.565751 | 0.182071 | 0.693757 | 0.541900 |
| Top-K | 9 | 1.117308 | 1.404469 | 1.860949 | 0.826877 |
| Joins | 24 | 1.332806 | 3.480443 | 1.878146 | 1.267684 |
| Sets | 2 | 0.355070 | 0.157774 | 0.337656 | 0.283995 |
| Windows | 1 | 0.041469 | 0.099781 | 0.041377 | 0.043873 |
| Wide scans | 4 | 0.600137 | 0.001057 | 0.827775 | 0.435374 |
| TPC-H | 22 | 7.934540 | 11.536270 | 9.400832 | 7.256075 |

### SQL through Arrow by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.251713 | 0.721184 | 0.819154 | 0.395626 |
| Filters | 10 | 0.140819 | 0.258935 | 0.193469 | 0.093173 |
| Grouping | 25 | 1.382514 | 2.213933 | 1.880397 | 1.383416 |
| Distinct | 5 | 0.569359 | 0.189554 | 0.696909 | 0.544977 |
| Top-K | 9 | 1.125493 | 1.427929 | 1.867631 | 0.832846 |
| Joins | 24 | 1.352074 | 3.516233 | 1.895378 | 1.283957 |
| Sets | 2 | 0.356603 | 0.160593 | 0.339093 | 0.285297 |
| Windows | 1 | 0.042200 | 0.101164 | 0.042069 | 0.044531 |
| Wide scans | 4 | 0.655470 | 0.064420 | 0.881556 | 0.488713 |
| TPC-H | 22 | 8.018327 | 11.646497 | 9.488902 | 7.333743 |

## Matched answers on local inputs and saved competitors (109)

| Clock in seconds | ShardLoom Parquet | ShardLoom Direct Vortex | ShardLoom ORC | ShardLoom Arrow IPC | Polars Parquet | DuckDB Parquet | DataFusion Parquet |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Imports | 0.014804 | 0.014786 | 0.014925 | 0.014963 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.158963 | 0.155349 | 0.158036 | 0.159146 | 0.000368 | 0.052136 | 0.002136 |
| Registration | 0.000913 | 0.000890 | 0.000913 | 0.000917 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.174680 | 0.171025 | 0.173874 | 0.175027 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.037920 | 0.038769 | 0.037458 | 0.037373 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 12.923393 | 19.102603 | 17.008167 | 11.716466 | — | — | — |
| Other work inside `collect()` | 0.076713 | 0.190259 | 0.066670 | 0.060519 | — | — | — |
| Public `collect()` | 13.000105 | 19.292862 | 17.074837 | 11.776985 | 2.318495 | — | — |
| Arrow export | 0.226798 | 0.223197 | 0.222791 | 0.225454 | 0.214507 | — | — |
| Execution through Arrow | 13.226904 | 19.516059 | 17.297628 | 12.002439 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 13.264824 | 19.554828 | 17.335086 | 12.039811 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 13.439504 | 19.725853 | 17.508961 | 12.214838 | 2.863094 | 3.470457 | 3.330499 |

## Local Parquet timing on 109 common answers

| Clock in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014804 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.158963 | 0.000368 | 0.052136 | 0.002136 |
| Parquet registration | 0.000913 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.174680 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.037920 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 12.923393 | — | — | — |
| Other work inside `collect()` | 0.076713 | — | — | — |
| Public `collect()` | 13.000105 | 2.318495 | — | — |
| Arrow export | 0.226798 | 0.214507 | — | — |
| Execution through Arrow | 13.226904 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 13.264824 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 13.439504 | 2.863094 | 3.470457 | 3.330499 |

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
| TPC-H | 21 | 57.24% | 0.004127 | 7.397581 | 0.019217 | 0.001844 | 7.422769 |
| Joins | 24 | 10.31% | 0.003347 | 1.332806 | 0.014396 | 0.001525 | 1.352074 |
| Grouping | 24 | 9.91% | 0.007641 | 1.280706 | 0.013654 | 0.046322 | 1.348323 |
| Top-K | 9 | 8.65% | 0.001165 | 1.117308 | 0.006265 | 0.000755 | 1.125493 |
| Wide scans | 4 | 4.64% | 0.004957 | 0.600137 | 0.004536 | 0.045841 | 0.655470 |
| Distinct | 5 | 4.38% | 0.000620 | 0.565751 | 0.002655 | 0.000334 | 0.569359 |
| Sets | 2 | 2.75% | 0.000280 | 0.355070 | 0.001119 | 0.000134 | 0.356603 |
| Filters | 10 | 1.03% | 0.001500 | 0.133285 | 0.005398 | 0.000636 | 0.140819 |
| Lookups | 9 | 0.77% | 0.014150 | 0.099281 | 0.008928 | 0.129355 | 0.251713 |
| Windows | 1 | 0.32% | 0.000134 | 0.041469 | 0.000544 | 0.000053 | 0.042200 |
| **All common answers** | 109 | 100.00% | 0.037920 | 12.923393 | 0.076713 | 0.226798 | 13.264824 |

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
| TPC-H (21) | 7.422769 | 0.552114 | 0.697298 | 0.739641 |
| Standard (80) | 5.200337 | 1.686237 | 2.184582 | 1.813931 |
| Constrained (8) | 0.641718 | 0.302932 | 0.346990 | 0.393777 |

## Query families on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H (21) | 7.422769 | 0.552114 | 0.697298 | 0.739641 |
| Joins (24) | 1.352074 | 0.488573 | 0.541368 | 0.469454 |
| Grouping (24) | 1.348323 | 0.628147 | 0.714763 | 0.756354 |
| Top-K (9) | 1.125493 | 0.259313 | 0.410632 | 0.390498 |
| Wide scans (4) | 0.655470 | 0.245560 | 0.386887 | 0.254965 |
| Distinct (5) | 0.569359 | 0.062900 | 0.094539 | 0.057761 |
| Sets (2) | 0.356603 | 0.040427 | 0.061786 | 0.039111 |
| Lookups (9) | 0.251713 | 0.194148 | 0.226643 | 0.143170 |
| Filters (10) | 0.140819 | 0.065741 | 0.089436 | 0.086885 |
| Windows (1) | 0.042200 | 0.004359 | 0.005518 | 0.009512 |

## Original categories on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H query workload (21) | 7.422769 | 0.552114 | 0.697298 | 0.739641 |
| Distribution sensitivity (33) | 1.705855 | 0.697738 | 0.805437 | 0.632589 |
| Projection & width (12) | 1.516502 | 0.436603 | 0.714045 | 0.591200 |
| Join scale & fanout (16) | 1.094474 | 0.349980 | 0.400698 | 0.338066 |
| Constrained memory (8) | 0.641718 | 0.302932 | 0.346990 | 0.393777 |
| Event analytics mix (11) | 0.443404 | 0.102966 | 0.135910 | 0.143847 |
| Operational BI mix (8) | 0.440103 | 0.098949 | 0.128492 | 0.108228 |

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
| SQL through Arrow | 13.865002 | 13.894573 | 0.029571 |
| Including session setup | 14.037781 | 14.069253 | 0.031473 |

**Drop** on the SQL-through-Arrow total.
