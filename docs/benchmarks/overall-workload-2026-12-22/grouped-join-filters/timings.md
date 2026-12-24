## ShardLoom by input on the same build

File preparation is separate. Only the full Parquet workflow determines retention.

| Clock in seconds, 111 calls | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014893 | 0.014677 | 0.014616 | 0.014848 |
| Context creation | 0.159983 | 0.156211 | 0.156188 | 0.159963 |
| Registration | 0.000914 | 0.000896 | 0.000901 | 0.000923 |
| Session setup | 0.175790 | 0.171784 | 0.171706 | 0.175734 |
| SQL declaration | 0.042988 | 0.043855 | 0.042213 | 0.043539 |
| Engine execution | 11.309822 | 19.355543 | 15.820225 | 10.755205 |
| Other work inside `collect()` | 0.077905 | 0.194070 | 0.067640 | 0.063908 |
| Public `collect()` | 11.387728 | 19.549612 | 15.887865 | 10.819113 |
| Arrow export | 0.282563 | 0.274829 | 0.275823 | 0.285255 |
| Execution through Arrow | 11.670291 | 19.824441 | 16.163688 | 11.104369 |
| **SQL through Arrow** | 11.713278 | 19.868296 | 16.205901 | 11.147908 |
| **With session setup** | 11.889069 | 20.040080 | 16.377607 | 11.323641 |

### Engine execution by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.098085 | 0.554231 | 0.652402 | 0.259376 |
| Filters | 10 | 0.137301 | 0.242321 | 0.184532 | 0.088694 |
| Grouping | 25 | 1.181406 | 1.968959 | 1.652645 | 1.182293 |
| Distinct | 5 | 0.168642 | 0.184256 | 0.199168 | 0.152226 |
| Top-K | 9 | 0.563008 | 1.390681 | 1.814818 | 0.800202 |
| Joins | 24 | 1.342713 | 3.263592 | 1.832535 | 1.299580 |
| Sets | 2 | 0.349955 | 0.157307 | 0.339003 | 0.290221 |
| Windows | 1 | 0.039303 | 0.095799 | 0.041833 | 0.042288 |
| Wide scans | 4 | 0.596198 | 0.001057 | 0.774709 | 0.444117 |
| TPC-H | 22 | 6.833212 | 11.497338 | 8.328580 | 6.196208 |

### SQL through Arrow by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.257499 | 0.720879 | 0.805750 | 0.417561 |
| Filters | 10 | 0.145003 | 0.257213 | 0.191195 | 0.095349 |
| Grouping | 25 | 1.248669 | 2.052450 | 1.717304 | 1.246818 |
| Distinct | 5 | 0.172113 | 0.191666 | 0.202289 | 0.155435 |
| Top-K | 9 | 0.570980 | 1.414352 | 1.821423 | 0.806395 |
| Joins | 24 | 1.361863 | 3.299500 | 1.849418 | 1.317130 |
| Sets | 2 | 0.351470 | 0.160067 | 0.340387 | 0.291623 |
| Windows | 1 | 0.040074 | 0.097197 | 0.042448 | 0.042976 |
| Wide scans | 4 | 0.651441 | 0.066003 | 0.827633 | 0.498752 |
| TPC-H | 22 | 6.914167 | 11.608970 | 8.408054 | 6.275868 |

## Matched answers on local inputs and saved competitors (109)

| Clock in seconds | ShardLoom Parquet | ShardLoom Direct Vortex | ShardLoom ORC | ShardLoom Arrow IPC | Polars Parquet | DuckDB Parquet | DataFusion Parquet |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Imports | 0.014893 | 0.014677 | 0.014616 | 0.014848 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.159983 | 0.156211 | 0.156188 | 0.159963 | 0.000368 | 0.052136 | 0.002136 |
| Registration | 0.000914 | 0.000896 | 0.000901 | 0.000923 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.175790 | 0.171784 | 0.171706 | 0.175734 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.038277 | 0.039184 | 0.037536 | 0.038330 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 10.686950 | 18.583893 | 15.103457 | 10.123521 | — | — | — |
| Other work inside `collect()` | 0.075814 | 0.189810 | 0.065723 | 0.062004 | — | — | — |
| Public `collect()` | 10.762765 | 18.773703 | 15.169180 | 10.185525 | 2.318495 | — | — |
| Arrow export | 0.232342 | 0.223898 | 0.226248 | 0.234138 | 0.214507 | — | — |
| Execution through Arrow | 10.995107 | 18.997601 | 15.395428 | 10.419663 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 11.033384 | 19.036785 | 15.432964 | 10.457993 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 11.209175 | 19.208569 | 15.604670 | 10.633727 | 2.863094 | 3.470457 | 3.330499 |

## Local Parquet timing on 109 common answers

| Clock in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014893 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.159983 | 0.000368 | 0.052136 | 0.002136 |
| Parquet registration | 0.000914 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.175790 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.038277 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 10.686950 | — | — | — |
| Other work inside `collect()` | 0.075814 | — | — | — |
| Public `collect()` | 10.762765 | 2.318495 | — | — |
| Arrow export | 0.232342 | 0.214507 | — | — |
| Execution through Arrow | 10.995107 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 11.033384 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 11.209175 | 2.863094 | 3.470457 | 3.330499 |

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
| TPC-H | 21 | 58.43% | 0.004046 | 6.244620 | 0.018829 | 0.001789 | 6.269283 |
| Joins | 24 | 12.56% | 0.003316 | 1.342713 | 0.014288 | 0.001547 | 1.361863 |
| Grouping | 24 | 10.73% | 0.007621 | 1.147126 | 0.013598 | 0.045313 | 1.213658 |
| Wide scans | 4 | 5.58% | 0.004926 | 0.596198 | 0.004442 | 0.045874 | 0.651441 |
| Top-K | 9 | 5.27% | 0.001130 | 0.563008 | 0.006112 | 0.000730 | 0.570980 |
| Sets | 2 | 3.27% | 0.000278 | 0.349955 | 0.001106 | 0.000131 | 0.351470 |
| Distinct | 5 | 1.58% | 0.000627 | 0.168642 | 0.002557 | 0.000287 | 0.172113 |
| Filters | 10 | 1.28% | 0.001496 | 0.137301 | 0.005575 | 0.000631 | 0.145003 |
| Lookups | 9 | 0.92% | 0.014685 | 0.098085 | 0.008761 | 0.135968 | 0.257499 |
| Windows | 1 | 0.37% | 0.000152 | 0.039303 | 0.000547 | 0.000072 | 0.040074 |
| **All common answers** | 109 | 100.00% | 0.038277 | 10.686950 | 0.075814 | 0.232342 | 11.033384 |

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
| TPC-H (21) | 6.269283 | 0.552114 | 0.697298 | 0.739641 |
| Standard (80) | 4.277043 | 1.686237 | 2.184582 | 1.813931 |
| Constrained (8) | 0.487058 | 0.302932 | 0.346990 | 0.393777 |

## Query families on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H (21) | 6.269283 | 0.552114 | 0.697298 | 0.739641 |
| Joins (24) | 1.361863 | 0.488573 | 0.541368 | 0.469454 |
| Grouping (24) | 1.213658 | 0.628147 | 0.714763 | 0.756354 |
| Wide scans (4) | 0.651441 | 0.245560 | 0.386887 | 0.254965 |
| Top-K (9) | 0.570980 | 0.259313 | 0.410632 | 0.390498 |
| Sets (2) | 0.351470 | 0.040427 | 0.061786 | 0.039111 |
| Lookups (9) | 0.257499 | 0.194148 | 0.226643 | 0.143170 |
| Distinct (5) | 0.172113 | 0.062900 | 0.094539 | 0.057761 |
| Filters (10) | 0.145003 | 0.065741 | 0.089436 | 0.086885 |
| Windows (1) | 0.040074 | 0.004359 | 0.005518 | 0.009512 |

## Original categories on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H query workload (21) | 6.269283 | 0.552114 | 0.697298 | 0.739641 |
| Distribution sensitivity (33) | 1.332105 | 0.697738 | 0.805437 | 0.632589 |
| Join scale & fanout (16) | 1.102007 | 0.349980 | 0.400698 | 0.338066 |
| Projection & width (12) | 0.958075 | 0.436603 | 0.714045 | 0.591200 |
| Constrained memory (8) | 0.487058 | 0.302932 | 0.346990 | 0.393777 |
| Event analytics mix (11) | 0.444515 | 0.102966 | 0.135910 | 0.143847 |
| Operational BI mix (8) | 0.440341 | 0.098949 | 0.128492 | 0.108228 |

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
| SQL through Arrow | 11.695604 | 11.713278 | 0.017674 |
| Including session setup | 11.869214 | 11.889069 | 0.019855 |

**Drop** on the SQL-through-Arrow total.
