## ShardLoom by input on the same build

File preparation is separate. Only the full Parquet workflow determines retention.

| Clock in seconds, 111 calls | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014700 | 0.014496 | 0.014589 | 0.014510 |
| Context creation | 0.157036 | 0.155316 | 0.155986 | 0.157870 |
| Registration | 0.000910 | 0.000900 | 0.000901 | 0.000919 |
| Session setup | 0.172645 | 0.170712 | 0.171477 | 0.173299 |
| SQL declaration | 0.044104 | 0.045177 | 0.043302 | 0.043727 |
| Engine execution | 14.140587 | 20.971993 | 18.883209 | 13.677452 |
| Other work inside `collect()` | 0.078577 | 0.194269 | 0.069396 | 0.063540 |
| Public `collect()` | 14.219164 | 21.166262 | 18.952605 | 13.740992 |
| Arrow export | 0.279082 | 0.276303 | 0.276441 | 0.277893 |
| Execution through Arrow | 14.498246 | 21.442565 | 19.229047 | 14.018885 |
| **SQL through Arrow** | 14.542350 | 21.487741 | 19.272348 | 14.062612 |
| **With session setup** | 14.714995 | 21.658453 | 19.443825 | 14.235911 |

### Engine execution by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.097059 | 0.543064 | 0.654474 | 0.267686 |
| Filters | 10 | 0.137915 | 0.240359 | 0.185948 | 0.089470 |
| Grouping | 25 | 1.491893 | 3.005867 | 2.792793 | 2.107309 |
| Distinct | 5 | 0.562499 | 0.181443 | 0.692053 | 0.549868 |
| Top-K | 9 | 1.115843 | 1.390135 | 1.793316 | 0.824995 |
| Joins | 24 | 1.345730 | 3.359787 | 1.868024 | 1.271158 |
| Sets | 2 | 0.351461 | 0.154072 | 0.341958 | 0.285128 |
| Windows | 1 | 0.038907 | 0.096152 | 0.041575 | 0.041740 |
| Wide scans | 4 | 0.603034 | 0.001067 | 0.791905 | 0.433258 |
| TPC-H | 22 | 8.396244 | 12.000047 | 9.721163 | 7.806840 |

### SQL through Arrow by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.251075 | 0.709909 | 0.805596 | 0.424363 |
| Filters | 10 | 0.145452 | 0.255279 | 0.192563 | 0.096067 |
| Grouping | 25 | 1.561188 | 3.092318 | 2.858572 | 2.171693 |
| Distinct | 5 | 0.566045 | 0.189100 | 0.695322 | 0.552993 |
| Top-K | 9 | 1.123947 | 1.413622 | 1.800098 | 0.831161 |
| Joins | 24 | 1.365022 | 3.395857 | 1.885404 | 1.287766 |
| Sets | 2 | 0.353007 | 0.156923 | 0.343306 | 0.286492 |
| Windows | 1 | 0.039620 | 0.097549 | 0.042195 | 0.042414 |
| Wide scans | 4 | 0.661045 | 0.065762 | 0.846782 | 0.487487 |
| TPC-H | 22 | 8.475949 | 12.111423 | 9.802511 | 7.882176 |

## Matched answers on local inputs and saved competitors (109)

| Clock in seconds | ShardLoom Parquet | ShardLoom Direct Vortex | ShardLoom ORC | ShardLoom Arrow IPC | Polars Parquet | DuckDB Parquet | DataFusion Parquet |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Imports | 0.014700 | 0.014496 | 0.014589 | 0.014510 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.157036 | 0.155316 | 0.155986 | 0.157870 | 0.000368 | 0.052136 | 0.002136 |
| Registration | 0.000910 | 0.000900 | 0.000901 | 0.000919 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.172645 | 0.170712 | 0.171477 | 0.173299 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.038653 | 0.040416 | 0.038495 | 0.038673 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 13.293957 | 19.997364 | 17.915542 | 12.795273 | — | — | — |
| Other work inside `collect()` | 0.076387 | 0.189914 | 0.067433 | 0.061615 | — | — | — |
| Public `collect()` | 13.370344 | 20.187278 | 17.982976 | 12.856888 | 2.318495 | — | — |
| Arrow export | 0.231319 | 0.225035 | 0.225835 | 0.231197 | 0.214507 | — | — |
| Execution through Arrow | 13.601663 | 20.412314 | 18.208811 | 13.088084 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 13.640316 | 20.452730 | 18.247306 | 13.126758 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 13.812961 | 20.623441 | 18.418783 | 13.300057 | 2.863094 | 3.470457 | 3.330499 |

## Local Parquet timing on 109 common answers

| Clock in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014700 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.157036 | 0.000368 | 0.052136 | 0.002136 |
| Parquet registration | 0.000910 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.172645 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.038653 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 13.293957 | — | — | — |
| Other work inside `collect()` | 0.076387 | — | — | — |
| Public `collect()` | 13.370344 | 2.318495 | — | — |
| Arrow export | 0.231319 | 0.214507 | — | — |
| Execution through Arrow | 13.601663 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 13.640316 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 13.812961 | 2.863094 | 3.470457 | 3.330499 |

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
| TPC-H | 21 | 57.05% | 0.004149 | 7.583871 | 0.019086 | 0.001798 | 7.608904 |
| Grouping | 24 | 10.96% | 0.007757 | 1.457636 | 0.013667 | 0.047137 | 1.526198 |
| Joins | 24 | 10.12% | 0.003411 | 1.345730 | 0.014374 | 0.001507 | 1.365022 |
| Top-K | 9 | 8.39% | 0.001179 | 1.115843 | 0.006195 | 0.000730 | 1.123947 |
| Wide scans | 4 | 4.54% | 0.005159 | 0.603034 | 0.004554 | 0.048299 | 0.661045 |
| Distinct | 5 | 4.23% | 0.000619 | 0.562499 | 0.002599 | 0.000327 | 0.566045 |
| Sets | 2 | 2.64% | 0.000279 | 0.351461 | 0.001136 | 0.000131 | 0.353007 |
| Filters | 10 | 1.04% | 0.001475 | 0.137915 | 0.005438 | 0.000624 | 0.145452 |
| Lookups | 9 | 0.73% | 0.014485 | 0.097059 | 0.008815 | 0.130715 | 0.251075 |
| Windows | 1 | 0.29% | 0.000140 | 0.038907 | 0.000523 | 0.000050 | 0.039620 |
| **All common answers** | 109 | 100.00% | 0.038653 | 13.293957 | 0.076387 | 0.231319 | 13.640316 |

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
| TPC-H (21) | 7.608904 | 0.552114 | 0.697298 | 0.739641 |
| Standard (80) | 5.350395 | 1.686237 | 2.184582 | 1.813931 |
| Constrained (8) | 0.681016 | 0.302932 | 0.346990 | 0.393777 |

## Query families on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H (21) | 7.608904 | 0.552114 | 0.697298 | 0.739641 |
| Grouping (24) | 1.526198 | 0.628147 | 0.714763 | 0.756354 |
| Joins (24) | 1.365022 | 0.488573 | 0.541368 | 0.469454 |
| Top-K (9) | 1.123947 | 0.259313 | 0.410632 | 0.390498 |
| Wide scans (4) | 0.661045 | 0.245560 | 0.386887 | 0.254965 |
| Distinct (5) | 0.566045 | 0.062900 | 0.094539 | 0.057761 |
| Sets (2) | 0.353007 | 0.040427 | 0.061786 | 0.039111 |
| Lookups (9) | 0.251075 | 0.194148 | 0.226643 | 0.143170 |
| Filters (10) | 0.145452 | 0.065741 | 0.089436 | 0.086885 |
| Windows (1) | 0.039620 | 0.004359 | 0.005518 | 0.009512 |

## Original categories on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H query workload (21) | 7.608904 | 0.552114 | 0.697298 | 0.739641 |
| Distribution sensitivity (33) | 1.843101 | 0.697738 | 0.805437 | 0.632589 |
| Projection & width (12) | 1.519419 | 0.436603 | 0.714045 | 0.591200 |
| Join scale & fanout (16) | 1.103080 | 0.349980 | 0.400698 | 0.338066 |
| Constrained memory (8) | 0.681016 | 0.302932 | 0.346990 | 0.393777 |
| Event analytics mix (11) | 0.446664 | 0.102966 | 0.135910 | 0.143847 |
| Operational BI mix (8) | 0.438131 | 0.098949 | 0.128492 | 0.108228 |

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
| SQL through Arrow | 15.451636 | 14.542350 | -0.909286 |
| Including session setup | 15.624301 | 14.714995 | -0.909306 |

**Retain** on the SQL-through-Arrow total.
