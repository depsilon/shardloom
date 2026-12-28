## ShardLoom by input on the same build

File preparation is separate. Only the full Parquet workflow determines retention.

| Clock in seconds, 111 calls | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.015050 | 0.014546 | 0.014685 | 0.014921 |
| Context creation | 0.161907 | 0.156303 | 0.156338 | 0.158867 |
| Registration | 0.000921 | 0.000896 | 0.000894 | 0.000908 |
| Session setup | 0.177877 | 0.171745 | 0.171917 | 0.174697 |
| SQL declaration | 0.043201 | 0.044261 | 0.042433 | 0.042951 |
| Engine execution | 5.727168 | 10.366930 | 8.031624 | 5.363086 |
| Other work inside `collect()` | 0.078580 | 0.193551 | 0.069197 | 0.063119 |
| Public `collect()` | 5.805747 | 10.560482 | 8.100821 | 5.426205 |
| Arrow export | 0.283764 | 0.278568 | 0.274604 | 0.278354 |
| Execution through Arrow | 6.089511 | 10.839050 | 8.375425 | 5.704559 |
| **SQL through Arrow** | 6.132712 | 10.883312 | 8.417858 | 5.747509 |
| **With session setup** | 6.310590 | 11.055057 | 8.589775 | 5.922206 |

### Engine execution by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.079459 | 0.445562 | 0.318587 | 0.217052 |
| Filters | 10 | 0.139899 | 0.240313 | 0.171029 | 0.085353 |
| Grouping | 25 | 0.889044 | 1.643352 | 1.313220 | 0.901162 |
| Distinct | 5 | 0.065253 | 0.141134 | 0.071748 | 0.044452 |
| Top-K | 9 | 0.345020 | 1.097294 | 1.050222 | 0.538715 |
| Joins | 24 | 1.274304 | 3.173230 | 1.520195 | 1.183181 |
| Sets | 2 | 0.052211 | 0.075094 | 0.049749 | 0.029462 |
| Windows | 1 | 0.012032 | 0.067134 | 0.013675 | 0.014658 |
| Wide scans | 4 | 0.607366 | 0.000755 | 0.774136 | 0.434431 |
| TPC-H | 22 | 2.262579 | 3.483061 | 2.749062 | 1.914620 |

### SQL through Arrow by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.240667 | 0.616461 | 0.468679 | 0.372691 |
| Filters | 10 | 0.147505 | 0.255082 | 0.177742 | 0.091796 |
| Grouping | 25 | 0.957225 | 1.726621 | 1.378109 | 0.965773 |
| Distinct | 5 | 0.068625 | 0.148060 | 0.074786 | 0.047380 |
| Top-K | 9 | 0.353017 | 1.120702 | 1.057034 | 0.544696 |
| Joins | 24 | 1.293311 | 3.209408 | 1.537288 | 1.199541 |
| Sets | 2 | 0.053716 | 0.077927 | 0.051078 | 0.031316 |
| Windows | 1 | 0.012745 | 0.068541 | 0.014336 | 0.015306 |
| Wide scans | 4 | 0.661622 | 0.064962 | 0.829977 | 0.488273 |
| TPC-H | 22 | 2.344279 | 3.595548 | 2.828830 | 1.990736 |

## Matched answers on local inputs and saved competitors (109)

| Clock in seconds | ShardLoom Parquet | ShardLoom Direct Vortex | ShardLoom ORC | ShardLoom Arrow IPC | Polars Parquet | DuckDB Parquet | DataFusion Parquet |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Imports | 0.015050 | 0.014546 | 0.014685 | 0.014921 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.161907 | 0.156303 | 0.156338 | 0.158867 | 0.000368 | 0.052136 | 0.002136 |
| Registration | 0.000921 | 0.000896 | 0.000894 | 0.000908 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.177877 | 0.171745 | 0.171917 | 0.174697 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.038207 | 0.039371 | 0.037743 | 0.037878 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 5.332000 | 9.851989 | 7.566411 | 4.980449 | — | — | — |
| Other work inside `collect()` | 0.076377 | 0.189145 | 0.067185 | 0.061135 | — | — | — |
| Public `collect()` | 5.408377 | 10.041134 | 7.633596 | 5.041584 | 2.318495 | — | — |
| Arrow export | 0.233607 | 0.226210 | 0.225172 | 0.230474 | 0.214507 | — | — |
| Execution through Arrow | 5.641984 | 10.267345 | 7.858768 | 5.272059 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 5.680191 | 10.306715 | 7.896510 | 5.309937 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 5.858068 | 10.478460 | 8.068427 | 5.484634 | 2.863094 | 3.470457 | 3.330499 |

## Local Parquet timing on 109 common answers

| Clock in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.015050 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.161907 | 0.000368 | 0.052136 | 0.002136 |
| Parquet registration | 0.000921 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.177877 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.038207 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 5.332000 | — | — | — |
| Other work inside `collect()` | 0.076377 | — | — | — |
| Public `collect()` | 5.408377 | 2.318495 | — | — |
| Arrow export | 0.233607 | 0.214507 | — | — |
| Execution through Arrow | 5.641984 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 5.680191 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 5.858068 | 2.863094 | 3.470457 | 3.330499 |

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
| Selective joins and late payloads | 11 | 1.346909 | 0.332927 | 1.013983 | 29.9% |
| Direct joins, outer joins and fanout | 22 | 0.991584 | 0.429731 | 0.561853 | 16.6% |
| Wide scans | 4 | 0.661622 | 0.204993 | 0.456629 | 13.5% |
| Grouping and DISTINCT | 30 | 1.061299 | 0.638792 | 0.422507 | 12.5% |
| Repeated inputs and subqueries | 9 | 0.602342 | 0.192092 | 0.410250 | 12.1% |
| Lookups and filters | 19 | 0.388172 | 0.158682 | 0.229490 | 6.8% |
| Decimal and conditional reductions | 2 | 0.208784 | 0.032820 | 0.175965 | 5.2% |
| Top-K | 9 | 0.353017 | 0.263112 | 0.089905 | 2.7% |
| Sets | 2 | 0.053716 | 0.036130 | 0.017586 | 0.5% |
| Windows | 1 | 0.012745 | 0.004359 | 0.008386 | 0.2% |
| **All common answers** | 109 | 5.680191 | 2.293637 | 3.386554 | 100.0% |

## ShardLoom query time by family

Each statement appears once. Engine time covers prepared query execution, including
input reads, decoding, operators, output construction, validation and certification.
A join in a TPC-H statement stays in TPC-H. The rows group whole queries.
Share uses the common cohort’s total engine time. The four time components
add to SQL through Arrow before rounding. Session setup is separate.

| Query family | Cases | Engine share | SQL declaration, s | Engine, s | Other collect, s | Arrow, s | SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| TPC-H | 21 | 35.66% | 0.003969 | 1.901328 | 0.019280 | 0.001809 | 1.926385 |
| Joins | 24 | 23.90% | 0.003301 | 1.274304 | 0.014158 | 0.001548 | 1.293311 |
| Grouping | 24 | 16.04% | 0.007711 | 0.855128 | 0.013693 | 0.046065 | 0.922597 |
| Wide scans | 4 | 11.39% | 0.004939 | 0.607366 | 0.004532 | 0.044785 | 0.661622 |
| Top-K | 9 | 6.47% | 0.001092 | 0.345020 | 0.006159 | 0.000745 | 0.353017 |
| Filters | 10 | 2.62% | 0.001522 | 0.139899 | 0.005464 | 0.000621 | 0.147505 |
| Lookups | 9 | 1.49% | 0.014681 | 0.079459 | 0.008954 | 0.137572 | 0.240667 |
| Distinct | 5 | 1.22% | 0.000601 | 0.065253 | 0.002485 | 0.000286 | 0.068625 |
| Sets | 2 | 0.98% | 0.000257 | 0.052211 | 0.001127 | 0.000121 | 0.053716 |
| Windows | 1 | 0.23% | 0.000132 | 0.012032 | 0.000526 | 0.000056 | 0.012745 |
| **All common answers** | 109 | 100.00% | 0.038207 | 5.332000 | 0.076377 | 0.233607 | 5.680191 |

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
| Standard (80) | 3.386191 | 1.686237 | 2.184582 | 1.813931 |
| TPC-H (21) | 1.926385 | 0.552114 | 0.697298 | 0.739641 |
| Constrained (8) | 0.367614 | 0.302932 | 0.346990 | 0.393777 |

## Query families on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H (21) | 1.926385 | 0.552114 | 0.697298 | 0.739641 |
| Joins (24) | 1.293311 | 0.488573 | 0.541368 | 0.469454 |
| Grouping (24) | 0.922597 | 0.628147 | 0.714763 | 0.756354 |
| Wide scans (4) | 0.661622 | 0.245560 | 0.386887 | 0.254965 |
| Top-K (9) | 0.353017 | 0.259313 | 0.410632 | 0.390498 |
| Lookups (9) | 0.240667 | 0.194148 | 0.226643 | 0.143170 |
| Filters (10) | 0.147505 | 0.065741 | 0.089436 | 0.086885 |
| Distinct (5) | 0.068625 | 0.062900 | 0.094539 | 0.057761 |
| Sets (2) | 0.053716 | 0.040427 | 0.061786 | 0.039111 |
| Windows (1) | 0.012745 | 0.004359 | 0.005518 | 0.009512 |

## Original categories on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H query workload (21) | 1.926385 | 0.552114 | 0.697298 | 0.739641 |
| Join scale & fanout (16) | 1.037653 | 0.349980 | 0.400698 | 0.338066 |
| Distribution sensitivity (33) | 0.991539 | 0.697738 | 0.805437 | 0.632589 |
| Projection & width (12) | 0.839443 | 0.436603 | 0.714045 | 0.591200 |
| Constrained memory (8) | 0.367614 | 0.302932 | 0.346990 | 0.393777 |
| Event analytics mix (11) | 0.273132 | 0.102966 | 0.135910 | 0.143847 |
| Operational BI mix (8) | 0.244424 | 0.098949 | 0.128492 | 0.108228 |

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
| SQL through Arrow | 6.272399 | 6.132712 | -0.139686 |
| Including session setup | 6.451242 | 6.310590 | -0.140652 |

**Retain** on the SQL-through-Arrow total.
