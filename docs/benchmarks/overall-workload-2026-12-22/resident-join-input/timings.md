## ShardLoom by input on the same build

File preparation is separate. Only the full Parquet workflow determines retention.

| Clock in seconds, 111 calls | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014858 | 0.014581 | 0.014684 | 0.014476 |
| Context creation | 0.159006 | 0.156397 | 0.156704 | 0.157158 |
| Registration | 0.000897 | 0.000909 | 0.000898 | 0.000915 |
| Session setup | 0.174761 | 0.171887 | 0.172286 | 0.172549 |
| SQL declaration | 0.042750 | 0.043870 | 0.042547 | 0.041967 |
| Engine execution | 10.476508 | 18.821290 | 14.955882 | 10.080733 |
| Other work inside `collect()` | 0.078419 | 0.193903 | 0.068643 | 0.062851 |
| Public `collect()` | 10.554928 | 19.015194 | 15.024525 | 10.143585 |
| Arrow export | 0.282670 | 0.270529 | 0.281631 | 0.290587 |
| Execution through Arrow | 10.837598 | 19.285722 | 15.306156 | 10.434172 |
| **SQL through Arrow** | 10.880347 | 19.329592 | 15.348703 | 10.476139 |
| **With session setup** | 11.055108 | 19.501479 | 15.520989 | 10.648687 |

### Engine execution by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.096602 | 0.557879 | 0.653541 | 0.261448 |
| Filters | 10 | 0.134752 | 0.248639 | 0.187807 | 0.089233 |
| Grouping | 25 | 1.218558 | 2.007269 | 1.688645 | 1.165667 |
| Distinct | 5 | 0.164217 | 0.185653 | 0.200348 | 0.148549 |
| Top-K | 9 | 0.562099 | 1.421093 | 1.823257 | 0.795183 |
| Joins | 24 | 1.348600 | 3.302303 | 1.869633 | 1.285153 |
| Sets | 2 | 0.148165 | 0.155218 | 0.137570 | 0.091879 |
| Windows | 1 | 0.039197 | 0.099990 | 0.041260 | 0.042967 |
| Wide scans | 4 | 0.600908 | 0.001087 | 0.827610 | 0.449316 |
| TPC-H | 22 | 6.163410 | 10.842160 | 7.526211 | 5.751339 |

### SQL through Arrow by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.250061 | 0.722877 | 0.804997 | 0.418549 |
| Filters | 10 | 0.142368 | 0.263537 | 0.194547 | 0.095973 |
| Grouping | 25 | 1.288597 | 2.090354 | 1.755461 | 1.230403 |
| Distinct | 5 | 0.167750 | 0.193024 | 0.203547 | 0.151549 |
| Top-K | 9 | 0.570072 | 1.444740 | 1.829943 | 0.801050 |
| Joins | 24 | 1.367868 | 3.338179 | 1.886645 | 1.301963 |
| Sets | 2 | 0.149649 | 0.158027 | 0.138923 | 0.093213 |
| Windows | 1 | 0.039939 | 0.101449 | 0.041934 | 0.043613 |
| Wide scans | 4 | 0.657819 | 0.065466 | 0.883825 | 0.505984 |
| TPC-H | 22 | 6.246222 | 10.951939 | 7.608880 | 5.833841 |

## Matched answers on local inputs and saved competitors (109)

| Clock in seconds | ShardLoom Parquet | ShardLoom Direct Vortex | ShardLoom ORC | ShardLoom Arrow IPC | Polars Parquet | DuckDB Parquet | DataFusion Parquet |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Imports | 0.014858 | 0.014581 | 0.014684 | 0.014476 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.159006 | 0.156397 | 0.156704 | 0.157158 | 0.000368 | 0.052136 | 0.002136 |
| Registration | 0.000897 | 0.000909 | 0.000898 | 0.000915 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.174761 | 0.171887 | 0.172286 | 0.172549 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.038065 | 0.039180 | 0.037865 | 0.037300 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 9.854277 | 18.058478 | 14.232460 | 9.428466 | — | — | — |
| Other work inside `collect()` | 0.076317 | 0.189592 | 0.066753 | 0.061026 | — | — | — |
| Public `collect()` | 9.930594 | 18.248070 | 14.299213 | 9.489492 | 2.318495 | — | — |
| Arrow export | 0.230871 | 0.221030 | 0.229016 | 0.235967 | 0.214507 | — | — |
| Execution through Arrow | 10.161465 | 18.469100 | 14.528228 | 9.725459 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 10.199530 | 18.508280 | 14.566094 | 9.762759 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 10.374291 | 18.680167 | 14.738380 | 9.935308 | 2.863094 | 3.470457 | 3.330499 |

## Local Parquet timing on 109 common answers

| Clock in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014858 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.159006 | 0.000368 | 0.052136 | 0.002136 |
| Parquet registration | 0.000897 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.174761 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.038065 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 9.854277 | — | — | — |
| Other work inside `collect()` | 0.076317 | — | — | — |
| Public `collect()` | 9.930594 | 2.318495 | — | — |
| Arrow export | 0.230871 | 0.214507 | — | — |
| Execution through Arrow | 10.161465 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 10.199530 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 10.374291 | 2.863094 | 3.470457 | 3.330499 |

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
| TPC-H | 21 | 56.58% | 0.004135 | 5.575749 | 0.019032 | 0.001801 | 5.600717 |
| Joins | 24 | 13.69% | 0.003345 | 1.348600 | 0.014367 | 0.001557 | 1.367868 |
| Grouping | 24 | 12.01% | 0.007602 | 1.183987 | 0.013707 | 0.047989 | 1.253285 |
| Wide scans | 4 | 6.10% | 0.005078 | 0.600908 | 0.004566 | 0.047268 | 0.657819 |
| Top-K | 9 | 5.70% | 0.001114 | 0.562099 | 0.006146 | 0.000713 | 0.570072 |
| Distinct | 5 | 1.67% | 0.000620 | 0.164217 | 0.002615 | 0.000298 | 0.167750 |
| Sets | 2 | 1.50% | 0.000266 | 0.148165 | 0.001107 | 0.000111 | 0.149649 |
| Filters | 10 | 1.37% | 0.001479 | 0.134752 | 0.005518 | 0.000620 | 0.142368 |
| Lookups | 9 | 0.98% | 0.014283 | 0.096602 | 0.008718 | 0.130458 | 0.250061 |
| Windows | 1 | 0.40% | 0.000144 | 0.039197 | 0.000540 | 0.000057 | 0.039939 |
| **All common answers** | 109 | 100.00% | 0.038065 | 9.854277 | 0.076317 | 0.230871 | 10.199530 |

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
| TPC-H (21) | 5.600717 | 0.552114 | 0.697298 | 0.739641 |
| Standard (80) | 4.107809 | 1.686237 | 2.184582 | 1.813931 |
| Constrained (8) | 0.491004 | 0.302932 | 0.346990 | 0.393777 |

## Query families on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H (21) | 5.600717 | 0.552114 | 0.697298 | 0.739641 |
| Joins (24) | 1.367868 | 0.488573 | 0.541368 | 0.469454 |
| Grouping (24) | 1.253285 | 0.628147 | 0.714763 | 0.756354 |
| Wide scans (4) | 0.657819 | 0.245560 | 0.386887 | 0.254965 |
| Top-K (9) | 0.570072 | 0.259313 | 0.410632 | 0.390498 |
| Lookups (9) | 0.250061 | 0.194148 | 0.226643 | 0.143170 |
| Distinct (5) | 0.167750 | 0.062900 | 0.094539 | 0.057761 |
| Sets (2) | 0.149649 | 0.040427 | 0.061786 | 0.039111 |
| Filters (10) | 0.142368 | 0.065741 | 0.089436 | 0.086885 |
| Windows (1) | 0.039939 | 0.004359 | 0.005518 | 0.009512 |

## Original categories on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H query workload (21) | 5.600717 | 0.552114 | 0.697298 | 0.739641 |
| Distribution sensitivity (33) | 1.347909 | 0.697738 | 0.805437 | 0.632589 |
| Join scale & fanout (16) | 1.111280 | 0.349980 | 0.400698 | 0.338066 |
| Projection & width (12) | 0.966427 | 0.436603 | 0.714045 | 0.591200 |
| Constrained memory (8) | 0.491004 | 0.302932 | 0.346990 | 0.393777 |
| Event analytics mix (11) | 0.356667 | 0.102966 | 0.135910 | 0.143847 |
| Operational BI mix (8) | 0.325526 | 0.098949 | 0.128492 | 0.108228 |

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
| SQL through Arrow | 10.884283 | 10.880347 | -0.003935 |
| Including session setup | 11.059779 | 11.055108 | -0.004670 |

**Retain** on the SQL-through-Arrow total.
