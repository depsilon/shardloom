## ShardLoom by input on the same build

File preparation is separate. Only the full Parquet workflow determines retention.

| Clock in seconds, 111 calls | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014648 | 0.014693 | 0.014492 | 0.014545 |
| Context creation | 0.158448 | 0.155691 | 0.155534 | 0.157473 |
| Registration | 0.000922 | 0.000896 | 0.000894 | 0.000909 |
| Session setup | 0.174018 | 0.171280 | 0.170919 | 0.172928 |
| SQL declaration | 0.042464 | 0.043653 | 0.041861 | 0.042101 |
| Engine execution | 13.122144 | 19.751790 | 17.097497 | 11.972645 |
| Other work inside `collect()` | 0.077659 | 0.193757 | 0.068026 | 0.061752 |
| Public `collect()` | 13.199803 | 19.945547 | 17.165523 | 12.034397 |
| Arrow export | 0.278515 | 0.269169 | 0.268942 | 0.273268 |
| Execution through Arrow | 13.478318 | 20.214715 | 17.434465 | 12.307665 |
| **SQL through Arrow** | 13.520782 | 20.258369 | 17.476326 | 12.349765 |
| **With session setup** | 13.694800 | 20.429649 | 17.647245 | 12.522693 |

### Engine execution by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.098032 | 0.554213 | 0.662747 | 0.245464 |
| Filters | 10 | 0.134919 | 0.245302 | 0.186569 | 0.086260 |
| Grouping | 25 | 1.316312 | 2.161249 | 1.807953 | 1.331232 |
| Distinct | 5 | 0.163834 | 0.185957 | 0.200525 | 0.148174 |
| Top-K | 9 | 1.106537 | 1.387701 | 1.795256 | 0.793627 |
| Joins | 24 | 1.359166 | 3.408537 | 1.909274 | 1.288678 |
| Sets | 2 | 0.357594 | 0.160815 | 0.338929 | 0.277372 |
| Windows | 1 | 0.039365 | 0.094261 | 0.040852 | 0.043354 |
| Wide scans | 4 | 0.591694 | 0.001061 | 0.787493 | 0.434079 |
| TPC-H | 22 | 7.954692 | 11.552695 | 9.367897 | 7.324404 |

### SQL through Arrow by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.252125 | 0.719561 | 0.811202 | 0.393916 |
| Filters | 10 | 0.142477 | 0.260217 | 0.193267 | 0.092646 |
| Grouping | 25 | 1.384605 | 2.243793 | 1.871942 | 1.396544 |
| Distinct | 5 | 0.167241 | 0.193296 | 0.203558 | 0.151109 |
| Top-K | 9 | 1.114357 | 1.411247 | 1.801943 | 0.799493 |
| Joins | 24 | 1.377984 | 3.444391 | 1.926054 | 1.304917 |
| Sets | 2 | 0.359116 | 0.163638 | 0.340275 | 0.278637 |
| Windows | 1 | 0.040081 | 0.095631 | 0.041488 | 0.043998 |
| Wide scans | 4 | 0.646686 | 0.065159 | 0.841117 | 0.486968 |
| TPC-H | 22 | 8.036110 | 11.661436 | 9.445480 | 7.401538 |

## Matched answers on local inputs and saved competitors (109)

| Clock in seconds | ShardLoom Parquet | ShardLoom Direct Vortex | ShardLoom ORC | ShardLoom Arrow IPC | Polars Parquet | DuckDB Parquet | DataFusion Parquet |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Imports | 0.014648 | 0.014693 | 0.014492 | 0.014545 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.158448 | 0.155691 | 0.155534 | 0.157473 | 0.000368 | 0.052136 | 0.002136 |
| Registration | 0.000922 | 0.000896 | 0.000894 | 0.000909 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.174018 | 0.171280 | 0.170919 | 0.172928 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.037517 | 0.039027 | 0.037268 | 0.037165 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 12.501718 | 19.007694 | 16.373698 | 11.344569 | — | — | — |
| Other work inside `collect()` | 0.075502 | 0.189487 | 0.066103 | 0.059896 | — | — | — |
| Public `collect()` | 12.577221 | 19.197181 | 16.439801 | 11.404465 | 2.318495 | — | — |
| Arrow export | 0.228372 | 0.220791 | 0.221558 | 0.224219 | 0.214507 | — | — |
| Execution through Arrow | 12.805593 | 19.417972 | 16.661359 | 11.628684 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 12.843109 | 19.456999 | 16.698628 | 11.665849 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 13.017127 | 19.628279 | 16.869547 | 11.838777 | 2.863094 | 3.470457 | 3.330499 |

## Local Parquet timing on 109 common answers

| Clock in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014648 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.158448 | 0.000368 | 0.052136 | 0.002136 |
| Parquet registration | 0.000922 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.174018 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.037517 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 12.501718 | — | — | — |
| Other work inside `collect()` | 0.075502 | — | — | — |
| Public `collect()` | 12.577221 | 2.318495 | — | — |
| Arrow export | 0.228372 | 0.214507 | — | — |
| Execution through Arrow | 12.805593 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 12.843109 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 13.017127 | 2.863094 | 3.470457 | 3.330499 |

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
| TPC-H | 21 | 58.93% | 0.004060 | 7.367867 | 0.019014 | 0.001806 | 7.392748 |
| Joins | 24 | 10.87% | 0.003226 | 1.359166 | 0.014114 | 0.001479 | 1.377984 |
| Grouping | 24 | 10.26% | 0.007578 | 1.282711 | 0.013532 | 0.046474 | 1.350295 |
| Top-K | 9 | 8.85% | 0.001094 | 1.106537 | 0.005998 | 0.000728 | 1.114357 |
| Wide scans | 4 | 4.73% | 0.004977 | 0.591694 | 0.004463 | 0.045552 | 0.646686 |
| Sets | 2 | 2.86% | 0.000269 | 0.357594 | 0.001117 | 0.000136 | 0.359116 |
| Distinct | 5 | 1.31% | 0.000606 | 0.163834 | 0.002513 | 0.000288 | 0.167241 |
| Filters | 10 | 1.08% | 0.001466 | 0.134919 | 0.005483 | 0.000609 | 0.142477 |
| Lookups | 9 | 0.78% | 0.014110 | 0.098032 | 0.008742 | 0.131241 | 0.252125 |
| Windows | 1 | 0.31% | 0.000132 | 0.039365 | 0.000526 | 0.000057 | 0.040081 |
| **All common answers** | 109 | 100.00% | 0.037517 | 12.501718 | 0.075502 | 0.228372 | 12.843109 |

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
| TPC-H (21) | 7.392748 | 0.552114 | 0.697298 | 0.739641 |
| Standard (80) | 4.926512 | 1.686237 | 2.184582 | 1.813931 |
| Constrained (8) | 0.523849 | 0.302932 | 0.346990 | 0.393777 |

## Query families on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H (21) | 7.392748 | 0.552114 | 0.697298 | 0.739641 |
| Joins (24) | 1.377984 | 0.488573 | 0.541368 | 0.469454 |
| Grouping (24) | 1.350295 | 0.628147 | 0.714763 | 0.756354 |
| Top-K (9) | 1.114357 | 0.259313 | 0.410632 | 0.390498 |
| Wide scans (4) | 0.646686 | 0.245560 | 0.386887 | 0.254965 |
| Sets (2) | 0.359116 | 0.040427 | 0.061786 | 0.039111 |
| Lookups (9) | 0.252125 | 0.194148 | 0.226643 | 0.143170 |
| Distinct (5) | 0.167241 | 0.062900 | 0.094539 | 0.057761 |
| Filters (10) | 0.142477 | 0.065741 | 0.089436 | 0.086885 |
| Windows (1) | 0.040081 | 0.004359 | 0.005518 | 0.009512 |

## Original categories on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H query workload (21) | 7.392748 | 0.552114 | 0.697298 | 0.739641 |
| Projection & width (12) | 1.501200 | 0.436603 | 0.714045 | 0.591200 |
| Distribution sensitivity (33) | 1.417926 | 0.697738 | 0.805437 | 0.632589 |
| Join scale & fanout (16) | 1.119655 | 0.349980 | 0.400698 | 0.338066 |
| Constrained memory (8) | 0.523849 | 0.302932 | 0.346990 | 0.393777 |
| Operational BI mix (8) | 0.444192 | 0.098949 | 0.128492 | 0.108228 |
| Event analytics mix (11) | 0.443540 | 0.102966 | 0.135910 | 0.143847 |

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
| SQL through Arrow | 13.536111 | 13.520782 | -0.015329 |
| Including session setup | 13.709391 | 13.694800 | -0.014591 |

**Retain** on the SQL-through-Arrow total.
