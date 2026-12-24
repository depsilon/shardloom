## ShardLoom by input on the same build

File preparation is separate. Only the full Parquet workflow determines retention.

| Clock in seconds, 111 calls | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014602 | 0.014685 | 0.014544 | 0.014579 |
| Context creation | 0.155492 | 0.155553 | 0.156436 | 0.156186 |
| Registration | 0.000891 | 0.000903 | 0.000902 | 0.000916 |
| Session setup | 0.170984 | 0.171141 | 0.171883 | 0.171681 |
| SQL declaration | 0.042691 | 0.044033 | 0.042429 | 0.042851 |
| Engine execution | 14.774039 | 20.947369 | 18.994547 | 13.644525 |
| Other work inside `collect()` | 0.077939 | 0.194154 | 0.068453 | 0.062813 |
| Public `collect()` | 14.851978 | 21.141523 | 19.063000 | 13.707338 |
| Arrow export | 0.272530 | 0.269287 | 0.271386 | 0.273495 |
| Execution through Arrow | 15.124508 | 21.410810 | 19.334386 | 13.980833 |
| **SQL through Arrow** | 15.167200 | 21.454843 | 19.376815 | 14.023684 |
| **With session setup** | 15.338184 | 21.625984 | 19.548697 | 14.195365 |

### Engine execution by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.096956 | 0.552226 | 0.652867 | 0.255396 |
| Filters | 10 | 0.135745 | 0.241839 | 0.188318 | 0.087221 |
| Grouping | 25 | 2.027544 | 3.034928 | 2.802353 | 2.089781 |
| Distinct | 5 | 0.552410 | 0.179885 | 0.686221 | 0.539772 |
| Top-K | 9 | 1.115393 | 1.417463 | 1.802068 | 0.815322 |
| Joins | 24 | 1.340901 | 3.298222 | 1.842868 | 1.262918 |
| Sets | 2 | 0.355220 | 0.158850 | 0.339536 | 0.280510 |
| Windows | 1 | 0.038720 | 0.094500 | 0.041086 | 0.041623 |
| Wide scans | 4 | 0.609011 | 0.001098 | 0.791079 | 0.434573 |
| TPC-H | 22 | 8.502139 | 11.968359 | 9.848151 | 7.837409 |

### SQL through Arrow by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.249942 | 0.717709 | 0.802777 | 0.407794 |
| Filters | 10 | 0.143320 | 0.256794 | 0.195150 | 0.093739 |
| Grouping | 25 | 2.095324 | 3.118077 | 2.866175 | 2.154213 |
| Distinct | 5 | 0.555974 | 0.187308 | 0.689429 | 0.542837 |
| Top-K | 9 | 1.123468 | 1.440904 | 1.808766 | 0.821375 |
| Joins | 24 | 1.359849 | 3.334147 | 1.859867 | 1.279692 |
| Sets | 2 | 0.356722 | 0.161661 | 0.340895 | 0.281888 |
| Windows | 1 | 0.039453 | 0.095890 | 0.041752 | 0.042290 |
| Wide scans | 4 | 0.662215 | 0.065063 | 0.845146 | 0.487953 |
| TPC-H | 22 | 8.580932 | 12.077289 | 9.926858 | 7.911904 |

## Matched answers on local inputs and saved competitors (109)

| Clock in seconds | ShardLoom Parquet | ShardLoom Direct Vortex | ShardLoom ORC | ShardLoom Arrow IPC | Polars Parquet | DuckDB Parquet | DataFusion Parquet |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Imports | 0.014602 | 0.014685 | 0.014544 | 0.014579 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.155492 | 0.155553 | 0.156436 | 0.156186 | 0.000368 | 0.052136 | 0.002136 |
| Registration | 0.000891 | 0.000903 | 0.000902 | 0.000916 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.170984 | 0.171141 | 0.171883 | 0.171681 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.038039 | 0.039365 | 0.037649 | 0.038178 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 13.943861 | 19.981216 | 18.050029 | 12.789731 | — | — | — |
| Other work inside `collect()` | 0.075865 | 0.189787 | 0.066541 | 0.060994 | — | — | — |
| Public `collect()` | 14.019726 | 20.171003 | 18.116571 | 12.850725 | 2.318495 | — | — |
| Arrow export | 0.224984 | 0.220970 | 0.223102 | 0.226888 | 0.214507 | — | — |
| Execution through Arrow | 14.244710 | 20.391972 | 18.339673 | 13.077613 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 14.282749 | 20.431337 | 18.377322 | 13.115791 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 14.453733 | 20.602479 | 18.549204 | 13.287472 | 2.863094 | 3.470457 | 3.330499 |

## Local Parquet timing on 109 common answers

| Clock in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014602 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.155492 | 0.000368 | 0.052136 | 0.002136 |
| Parquet registration | 0.000891 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.170984 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.038039 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 13.943861 | — | — | — |
| Other work inside `collect()` | 0.075865 | — | — | — |
| Public `collect()` | 14.019726 | 2.318495 | — | — |
| Arrow export | 0.224984 | 0.214507 | — | — |
| Execution through Arrow | 14.244710 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 14.282749 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 14.453733 | 2.863094 | 3.470457 | 3.330499 |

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
| TPC-H | 21 | 55.26% | 0.004195 | 7.705739 | 0.019183 | 0.001841 | 7.730958 |
| Grouping | 24 | 14.30% | 0.007792 | 1.993767 | 0.013627 | 0.045662 | 2.060848 |
| Joins | 24 | 9.62% | 0.003332 | 1.340901 | 0.014132 | 0.001484 | 1.359849 |
| Top-K | 9 | 8.00% | 0.001157 | 1.115393 | 0.006180 | 0.000738 | 1.123468 |
| Wide scans | 4 | 4.37% | 0.004911 | 0.609011 | 0.004451 | 0.043842 | 0.662215 |
| Distinct | 5 | 3.96% | 0.000632 | 0.552410 | 0.002611 | 0.000321 | 0.555974 |
| Sets | 2 | 2.55% | 0.000281 | 0.355220 | 0.001097 | 0.000124 | 0.356722 |
| Filters | 10 | 0.97% | 0.001517 | 0.135745 | 0.005445 | 0.000613 | 0.143320 |
| Lookups | 9 | 0.70% | 0.014071 | 0.096956 | 0.008604 | 0.130310 | 0.249942 |
| Windows | 1 | 0.28% | 0.000150 | 0.038720 | 0.000535 | 0.000048 | 0.039453 |
| **All common answers** | 109 | 100.00% | 0.038039 | 13.943861 | 0.075865 | 0.224984 | 14.282749 |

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
| TPC-H (21) | 7.730958 | 0.552114 | 0.697298 | 0.739641 |
| Standard (80) | 5.731763 | 1.686237 | 2.184582 | 1.813931 |
| Constrained (8) | 0.820028 | 0.302932 | 0.346990 | 0.393777 |

## Query families on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H (21) | 7.730958 | 0.552114 | 0.697298 | 0.739641 |
| Grouping (24) | 2.060848 | 0.628147 | 0.714763 | 0.756354 |
| Joins (24) | 1.359849 | 0.488573 | 0.541368 | 0.469454 |
| Top-K (9) | 1.123468 | 0.259313 | 0.410632 | 0.390498 |
| Wide scans (4) | 0.662215 | 0.245560 | 0.386887 | 0.254965 |
| Distinct (5) | 0.555974 | 0.062900 | 0.094539 | 0.057761 |
| Sets (2) | 0.356722 | 0.040427 | 0.061786 | 0.039111 |
| Lookups (9) | 0.249942 | 0.194148 | 0.226643 | 0.143170 |
| Filters (10) | 0.143320 | 0.065741 | 0.089436 | 0.086885 |
| Windows (1) | 0.039453 | 0.004359 | 0.005518 | 0.009512 |

## Original categories on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H query workload (21) | 7.730958 | 0.552114 | 0.697298 | 0.739641 |
| Distribution sensitivity (33) | 2.222741 | 0.697738 | 0.805437 | 0.632589 |
| Projection & width (12) | 1.519256 | 0.436603 | 0.714045 | 0.591200 |
| Join scale & fanout (16) | 1.101571 | 0.349980 | 0.400698 | 0.338066 |
| Constrained memory (8) | 0.820028 | 0.302932 | 0.346990 | 0.393777 |
| Operational BI mix (8) | 0.445590 | 0.098949 | 0.128492 | 0.108228 |
| Event analytics mix (11) | 0.442605 | 0.102966 | 0.135910 | 0.143847 |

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
| SQL through Arrow | 16.236823 | 15.167200 | -1.069623 |
| Including session setup | 16.410907 | 15.338184 | -1.072723 |

**Retain** on the SQL-through-Arrow total.
