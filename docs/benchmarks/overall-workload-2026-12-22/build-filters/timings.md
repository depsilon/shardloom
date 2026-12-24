## ShardLoom by input on the same build

File preparation is separate. Only the full Parquet workflow determines retention.

| Clock in seconds, 111 calls | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014887 | 0.014353 | 0.014724 | 0.014594 |
| Context creation | 0.158548 | 0.155519 | 0.158261 | 0.160132 |
| Registration | 0.000918 | 0.000900 | 0.000917 | 0.000921 |
| Session setup | 0.174353 | 0.170772 | 0.173903 | 0.175647 |
| SQL declaration | 0.042765 | 0.043669 | 0.042700 | 0.042606 |
| Engine execution | 12.059886 | 19.341671 | 16.619822 | 11.444519 |
| Other work inside `collect()` | 0.078028 | 0.194930 | 0.068936 | 0.062121 |
| Public `collect()` | 12.137913 | 19.536601 | 16.688759 | 11.506640 |
| Arrow export | 0.275538 | 0.271161 | 0.278082 | 0.275219 |
| Execution through Arrow | 12.413451 | 19.807762 | 16.966840 | 11.781859 |
| **SQL through Arrow** | 12.456216 | 19.851431 | 17.009540 | 11.824465 |
| **With session setup** | 12.630569 | 20.022203 | 17.183443 | 12.000111 |

### Engine execution by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.098026 | 0.548165 | 0.667097 | 0.258800 |
| Filters | 10 | 0.135544 | 0.238418 | 0.189496 | 0.089346 |
| Grouping | 25 | 1.154985 | 1.971003 | 1.657705 | 1.150991 |
| Distinct | 5 | 0.162009 | 0.184023 | 0.198856 | 0.147874 |
| Top-K | 9 | 0.558819 | 1.402285 | 1.787175 | 0.807464 |
| Joins | 24 | 1.324343 | 3.360861 | 1.845916 | 1.277192 |
| Sets | 2 | 0.353647 | 0.159530 | 0.339285 | 0.285537 |
| Windows | 1 | 0.041309 | 0.095502 | 0.040436 | 0.043316 |
| Wide scans | 4 | 0.599833 | 0.001047 | 0.775733 | 0.427895 |
| TPC-H | 22 | 7.631371 | 11.380838 | 9.118124 | 6.956104 |

### SQL through Arrow by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.250685 | 0.713654 | 0.821960 | 0.410248 |
| Filters | 10 | 0.142999 | 0.253122 | 0.196211 | 0.095876 |
| Grouping | 25 | 1.222779 | 2.053797 | 1.722145 | 1.215337 |
| Distinct | 5 | 0.165536 | 0.191400 | 0.201943 | 0.150853 |
| Top-K | 9 | 0.566634 | 1.426114 | 1.793785 | 0.813389 |
| Joins | 24 | 1.343406 | 3.396937 | 1.863778 | 1.293556 |
| Sets | 2 | 0.355141 | 0.162356 | 0.340608 | 0.286820 |
| Windows | 1 | 0.042081 | 0.096865 | 0.041131 | 0.043967 |
| Wide scans | 4 | 0.655514 | 0.065860 | 0.830126 | 0.480984 |
| TPC-H | 22 | 7.711440 | 11.491325 | 9.197852 | 7.033436 |

## Matched answers on local inputs and saved competitors (109)

| Clock in seconds | ShardLoom Parquet | ShardLoom Direct Vortex | ShardLoom ORC | ShardLoom Arrow IPC | Polars Parquet | DuckDB Parquet | DataFusion Parquet |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Imports | 0.014887 | 0.014353 | 0.014724 | 0.014594 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.158548 | 0.155519 | 0.158261 | 0.160132 | 0.000368 | 0.052136 | 0.002136 |
| Registration | 0.000918 | 0.000900 | 0.000917 | 0.000921 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.174353 | 0.170772 | 0.173903 | 0.175647 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.037597 | 0.038996 | 0.038059 | 0.037400 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 11.463532 | 18.616653 | 15.908633 | 10.825076 | — | — | — |
| Other work inside `collect()` | 0.075859 | 0.190655 | 0.067027 | 0.060255 | — | — | — |
| Public `collect()` | 11.539390 | 18.807307 | 15.975660 | 10.885330 | 2.318495 | — | — |
| Arrow export | 0.227033 | 0.221008 | 0.228369 | 0.226217 | 0.214507 | — | — |
| Execution through Arrow | 11.766423 | 19.028315 | 16.204029 | 11.111548 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 11.804020 | 19.067311 | 16.242089 | 11.148948 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 11.978372 | 19.238083 | 16.415991 | 11.324594 | 2.863094 | 3.470457 | 3.330499 |

## Local Parquet timing on 109 common answers

| Clock in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014887 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.158548 | 0.000368 | 0.052136 | 0.002136 |
| Parquet registration | 0.000918 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.174353 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.037597 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 11.463532 | — | — | — |
| Other work inside `collect()` | 0.075859 | — | — | — |
| Public `collect()` | 11.539390 | 2.318495 | — | — |
| Arrow export | 0.227033 | 0.214507 | — | — |
| Execution through Arrow | 11.766423 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 11.804020 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 11.978372 | 2.863094 | 3.470457 | 3.330499 |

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
| TPC-H | 21 | 61.66% | 0.004115 | 7.067975 | 0.019045 | 0.001795 | 7.092931 |
| Joins | 24 | 11.55% | 0.003291 | 1.324343 | 0.014245 | 0.001526 | 1.343406 |
| Grouping | 24 | 9.79% | 0.007579 | 1.122027 | 0.013619 | 0.045868 | 1.189092 |
| Wide scans | 4 | 5.23% | 0.004976 | 0.599833 | 0.004444 | 0.046262 | 0.655514 |
| Top-K | 9 | 4.87% | 0.001066 | 0.558819 | 0.006024 | 0.000726 | 0.566634 |
| Sets | 2 | 3.08% | 0.000262 | 0.353647 | 0.001105 | 0.000127 | 0.355141 |
| Distinct | 5 | 1.41% | 0.000614 | 0.162009 | 0.002621 | 0.000292 | 0.165536 |
| Filters | 10 | 1.18% | 0.001469 | 0.135544 | 0.005380 | 0.000606 | 0.142999 |
| Lookups | 9 | 0.86% | 0.014077 | 0.098026 | 0.008815 | 0.129768 | 0.250685 |
| Windows | 1 | 0.36% | 0.000148 | 0.041309 | 0.000560 | 0.000063 | 0.042081 |
| **All common answers** | 109 | 100.00% | 0.037597 | 11.463532 | 0.075859 | 0.227033 | 11.804020 |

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
| TPC-H (21) | 7.092931 | 0.552114 | 0.697298 | 0.739641 |
| Standard (80) | 4.226321 | 1.686237 | 2.184582 | 1.813931 |
| Constrained (8) | 0.484768 | 0.302932 | 0.346990 | 0.393777 |

## Query families on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H (21) | 7.092931 | 0.552114 | 0.697298 | 0.739641 |
| Joins (24) | 1.343406 | 0.488573 | 0.541368 | 0.469454 |
| Grouping (24) | 1.189092 | 0.628147 | 0.714763 | 0.756354 |
| Wide scans (4) | 0.655514 | 0.245560 | 0.386887 | 0.254965 |
| Top-K (9) | 0.566634 | 0.259313 | 0.410632 | 0.390498 |
| Sets (2) | 0.355141 | 0.040427 | 0.061786 | 0.039111 |
| Lookups (9) | 0.250685 | 0.194148 | 0.226643 | 0.143170 |
| Distinct (5) | 0.165536 | 0.062900 | 0.094539 | 0.057761 |
| Filters (10) | 0.142999 | 0.065741 | 0.089436 | 0.086885 |
| Windows (1) | 0.042081 | 0.004359 | 0.005518 | 0.009512 |

## Original categories on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H query workload (21) | 7.092931 | 0.552114 | 0.697298 | 0.739641 |
| Distribution sensitivity (33) | 1.290383 | 0.697738 | 0.805437 | 0.632589 |
| Join scale & fanout (16) | 1.088633 | 0.349980 | 0.400698 | 0.338066 |
| Projection & width (12) | 0.963480 | 0.436603 | 0.714045 | 0.591200 |
| Constrained memory (8) | 0.484768 | 0.302932 | 0.346990 | 0.393777 |
| Event analytics mix (11) | 0.443905 | 0.102966 | 0.135910 | 0.143847 |
| Operational BI mix (8) | 0.439919 | 0.098949 | 0.128492 | 0.108228 |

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
| SQL through Arrow | 12.678326 | 12.456216 | -0.222110 |
| Including session setup | 12.851452 | 12.630569 | -0.220884 |

**Retain** on the SQL-through-Arrow total.
