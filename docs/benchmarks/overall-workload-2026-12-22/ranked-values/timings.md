## ShardLoom by input on the same build

File preparation is separate. Only the full Parquet workflow determines retention.

| Clock in seconds, 111 calls | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014741 | 0.014733 | 0.014315 | 0.014645 |
| Context creation | 0.157470 | 0.155630 | 0.156077 | 0.158490 |
| Registration | 0.000916 | 0.000902 | 0.000899 | 0.000908 |
| Session setup | 0.173126 | 0.171266 | 0.171292 | 0.174044 |
| SQL declaration | 0.042425 | 0.043763 | 0.041697 | 0.042279 |
| Engine execution | 12.280921 | 19.552553 | 16.681462 | 11.510204 |
| Other work inside `collect()` | 0.077702 | 0.193015 | 0.067843 | 0.062072 |
| Public `collect()` | 12.358623 | 19.745568 | 16.749305 | 11.572276 |
| Arrow export | 0.277278 | 0.269156 | 0.271694 | 0.275368 |
| Execution through Arrow | 12.635901 | 20.014724 | 17.020999 | 11.847644 |
| **SQL through Arrow** | 12.678326 | 20.058487 | 17.062696 | 11.889923 |
| **With session setup** | 12.851452 | 20.229753 | 17.233988 | 12.063966 |

### Engine execution by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.097825 | 0.549393 | 0.652161 | 0.253189 |
| Filters | 10 | 0.134821 | 0.243401 | 0.187517 | 0.086528 |
| Grouping | 25 | 1.170274 | 1.975764 | 1.656439 | 1.144749 |
| Distinct | 5 | 0.162763 | 0.183686 | 0.197548 | 0.147177 |
| Top-K | 9 | 0.560225 | 1.387281 | 1.796725 | 0.789776 |
| Joins | 24 | 1.338104 | 3.376117 | 1.859495 | 1.263773 |
| Sets | 2 | 0.357422 | 0.157811 | 0.338512 | 0.285352 |
| Windows | 1 | 0.039122 | 0.098947 | 0.040402 | 0.043445 |
| Wide scans | 4 | 0.598784 | 0.001055 | 0.782546 | 0.436073 |
| TPC-H | 22 | 7.821581 | 11.579097 | 9.170116 | 7.060141 |

### SQL through Arrow by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.250740 | 0.713772 | 0.801498 | 0.404033 |
| Filters | 10 | 0.142356 | 0.258244 | 0.194186 | 0.093092 |
| Grouping | 25 | 1.236724 | 2.058849 | 1.720302 | 1.209891 |
| Distinct | 5 | 0.166286 | 0.191083 | 0.200639 | 0.150192 |
| Top-K | 9 | 0.567994 | 1.410816 | 1.803280 | 0.795567 |
| Joins | 24 | 1.357086 | 3.411892 | 1.876480 | 1.279922 |
| Sets | 2 | 0.358964 | 0.160593 | 0.339830 | 0.286657 |
| Windows | 1 | 0.039858 | 0.100359 | 0.041055 | 0.044120 |
| Wide scans | 4 | 0.653682 | 0.064978 | 0.836636 | 0.489121 |
| TPC-H | 22 | 7.904635 | 11.687903 | 9.248791 | 7.137328 |

## Matched answers on local inputs and saved competitors (109)

| Clock in seconds | ShardLoom Parquet | ShardLoom Direct Vortex | ShardLoom ORC | ShardLoom Arrow IPC | Polars Parquet | DuckDB Parquet | DataFusion Parquet |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Imports | 0.014741 | 0.014733 | 0.014315 | 0.014645 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.157470 | 0.155630 | 0.156077 | 0.158490 | 0.000368 | 0.052136 | 0.002136 |
| Registration | 0.000916 | 0.000902 | 0.000899 | 0.000908 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.173126 | 0.171266 | 0.171292 | 0.174044 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.037514 | 0.038986 | 0.037148 | 0.037283 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 11.661022 | 18.800541 | 15.976413 | 10.889546 | — | — | — |
| Other work inside `collect()` | 0.075602 | 0.188762 | 0.065952 | 0.060237 | — | — | — |
| Public `collect()` | 11.736624 | 18.989303 | 16.042365 | 10.949783 | 2.318495 | — | — |
| Arrow export | 0.225627 | 0.220577 | 0.222890 | 0.226458 | 0.214507 | — | — |
| Execution through Arrow | 11.962251 | 19.209881 | 16.265255 | 11.176241 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 11.999765 | 19.248867 | 16.302402 | 11.213524 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 12.172891 | 19.420133 | 16.473694 | 11.387568 | 2.863094 | 3.470457 | 3.330499 |

## Local Parquet timing on 109 common answers

| Clock in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014741 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.157470 | 0.000368 | 0.052136 | 0.002136 |
| Parquet registration | 0.000916 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.173126 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.037514 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 11.661022 | — | — | — |
| Other work inside `collect()` | 0.075602 | — | — | — |
| Public `collect()` | 11.736624 | 2.318495 | — | — |
| Arrow export | 0.225627 | 0.214507 | — | — |
| Execution through Arrow | 11.962251 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 11.999765 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 12.172891 | 2.863094 | 3.470457 | 3.330499 |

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
| TPC-H | 21 | 62.05% | 0.004155 | 7.235407 | 0.019096 | 0.001835 | 7.260492 |
| Joins | 24 | 11.48% | 0.003286 | 1.338104 | 0.014175 | 0.001522 | 1.357086 |
| Grouping | 24 | 9.75% | 0.007492 | 1.136549 | 0.013544 | 0.044720 | 1.202306 |
| Wide scans | 4 | 5.13% | 0.004858 | 0.598784 | 0.004417 | 0.045624 | 0.653682 |
| Top-K | 9 | 4.80% | 0.001055 | 0.560225 | 0.005990 | 0.000724 | 0.567994 |
| Sets | 2 | 3.07% | 0.000272 | 0.357422 | 0.001135 | 0.000135 | 0.358964 |
| Distinct | 5 | 1.40% | 0.000621 | 0.162763 | 0.002589 | 0.000313 | 0.166286 |
| Filters | 10 | 1.16% | 0.001484 | 0.134821 | 0.005431 | 0.000620 | 0.142356 |
| Lookups | 9 | 0.84% | 0.014145 | 0.097825 | 0.008688 | 0.130082 | 0.250740 |
| Windows | 1 | 0.34% | 0.000147 | 0.039122 | 0.000537 | 0.000051 | 0.039858 |
| **All common answers** | 109 | 100.00% | 0.037514 | 11.661022 | 0.075602 | 0.225627 | 11.999765 |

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
| TPC-H (21) | 7.260492 | 0.552114 | 0.697298 | 0.739641 |
| Standard (80) | 4.256832 | 1.686237 | 2.184582 | 1.813931 |
| Constrained (8) | 0.482440 | 0.302932 | 0.346990 | 0.393777 |

## Query families on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H (21) | 7.260492 | 0.552114 | 0.697298 | 0.739641 |
| Joins (24) | 1.357086 | 0.488573 | 0.541368 | 0.469454 |
| Grouping (24) | 1.202306 | 0.628147 | 0.714763 | 0.756354 |
| Wide scans (4) | 0.653682 | 0.245560 | 0.386887 | 0.254965 |
| Top-K (9) | 0.567994 | 0.259313 | 0.410632 | 0.390498 |
| Sets (2) | 0.358964 | 0.040427 | 0.061786 | 0.039111 |
| Lookups (9) | 0.250740 | 0.194148 | 0.226643 | 0.143170 |
| Distinct (5) | 0.166286 | 0.062900 | 0.094539 | 0.057761 |
| Filters (10) | 0.142356 | 0.065741 | 0.089436 | 0.086885 |
| Windows (1) | 0.039858 | 0.004359 | 0.005518 | 0.009512 |

## Original categories on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H query workload (21) | 7.260492 | 0.552114 | 0.697298 | 0.739641 |
| Distribution sensitivity (33) | 1.303521 | 0.697738 | 0.805437 | 0.632589 |
| Join scale & fanout (16) | 1.102761 | 0.349980 | 0.400698 | 0.338066 |
| Projection & width (12) | 0.961118 | 0.436603 | 0.714045 | 0.591200 |
| Constrained memory (8) | 0.482440 | 0.302932 | 0.346990 | 0.393777 |
| Operational BI mix (8) | 0.446346 | 0.098949 | 0.128492 | 0.108228 |
| Event analytics mix (11) | 0.443086 | 0.102966 | 0.135910 | 0.143847 |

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
| SQL through Arrow | 13.171430 | 12.678326 | -0.493104 |
| Including session setup | 13.344612 | 12.851452 | -0.493160 |

**Retain** on the SQL-through-Arrow total.
