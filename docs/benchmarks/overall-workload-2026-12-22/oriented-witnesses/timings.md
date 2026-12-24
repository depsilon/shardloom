## ShardLoom by input on the same build

File preparation is separate. Only the full Parquet workflow determines retention.

| Clock in seconds, 111 calls | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014388 | 0.014522 | 0.014607 | 0.014525 |
| Context creation | 0.155524 | 0.155863 | 0.155709 | 0.155674 |
| Registration | 0.000903 | 0.000908 | 0.000903 | 0.000913 |
| Session setup | 0.170816 | 0.171292 | 0.171219 | 0.171113 |
| SQL declaration | 0.042559 | 0.043898 | 0.042870 | 0.042718 |
| Engine execution | 17.552101 | 23.089546 | 23.841660 | 16.533214 |
| Other work inside `collect()` | 0.077275 | 0.194343 | 0.068986 | 0.062923 |
| Public `collect()` | 17.629376 | 23.283889 | 23.910647 | 16.596137 |
| Arrow export | 0.270095 | 0.269998 | 0.272876 | 0.272363 |
| Execution through Arrow | 17.899471 | 23.553887 | 24.183523 | 16.868501 |
| **SQL through Arrow** | 17.942030 | 23.597785 | 24.226393 | 16.911218 |
| **With session setup** | 18.112845 | 23.769077 | 24.397612 | 17.082331 |

### Engine execution by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.096021 | 0.555874 | 0.819967 | 0.248320 |
| Filters | 10 | 0.133783 | 0.242341 | 0.260661 | 0.086897 |
| Grouping | 25 | 2.097863 | 3.036075 | 3.006812 | 2.081803 |
| Distinct | 5 | 0.561965 | 0.183826 | 0.720380 | 0.542410 |
| Top-K | 9 | 1.112879 | 1.410504 | 2.651401 | 0.818170 |
| Joins | 24 | 3.422744 | 4.928658 | 4.184499 | 3.289933 |
| Sets | 2 | 0.349990 | 0.157745 | 0.389534 | 0.285059 |
| Windows | 1 | 0.039294 | 0.095049 | 0.043015 | 0.044762 |
| Wide scans | 4 | 0.600124 | 0.001025 | 1.003937 | 0.435934 |
| TPC-H | 22 | 9.137437 | 12.478449 | 10.761453 | 8.699926 |

### SQL through Arrow by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.245557 | 0.722598 | 0.970294 | 0.398580 |
| Filters | 10 | 0.141241 | 0.257410 | 0.267435 | 0.093462 |
| Grouping | 25 | 2.164564 | 3.118743 | 3.072503 | 2.145784 |
| Distinct | 5 | 0.565548 | 0.191400 | 0.723694 | 0.545605 |
| Top-K | 9 | 1.120978 | 1.434017 | 2.658218 | 0.824132 |
| Joins | 24 | 3.441330 | 4.965229 | 4.201818 | 3.306265 |
| Sets | 2 | 0.351518 | 0.160569 | 0.390863 | 0.286406 |
| Windows | 1 | 0.040034 | 0.096487 | 0.043662 | 0.045475 |
| Wide scans | 4 | 0.654793 | 0.064924 | 1.057858 | 0.489344 |
| TPC-H | 22 | 9.216467 | 12.586408 | 10.840048 | 8.776166 |

## Matched answers on local inputs and saved competitors (109)

| Clock in seconds | ShardLoom Parquet | ShardLoom Direct Vortex | ShardLoom ORC | ShardLoom Arrow IPC | Polars Parquet | DuckDB Parquet | DataFusion Parquet |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Imports | 0.014388 | 0.014522 | 0.014607 | 0.014525 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.155524 | 0.155863 | 0.155709 | 0.155674 | 0.000368 | 0.052136 | 0.002136 |
| Registration | 0.000903 | 0.000908 | 0.000903 | 0.000913 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.170816 | 0.171292 | 0.171219 | 0.171113 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.037883 | 0.039297 | 0.038248 | 0.037916 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 16.731692 | 22.150619 | 22.903934 | 15.695914 | — | — | — |
| Other work inside `collect()` | 0.075223 | 0.190120 | 0.067099 | 0.061123 | — | — | — |
| Public `collect()` | 16.806915 | 22.340739 | 22.971032 | 15.757037 | 2.318495 | — | — |
| Arrow export | 0.222193 | 0.222024 | 0.224658 | 0.224781 | 0.214507 | — | — |
| Execution through Arrow | 17.029108 | 22.562763 | 23.195691 | 15.981818 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 17.066991 | 22.602060 | 23.233939 | 16.019734 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 17.237807 | 22.773352 | 23.405158 | 16.190846 | 2.863094 | 3.470457 | 3.330499 |

## Local Parquet timing on 109 common answers

| Clock in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014388 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.155524 | 0.000368 | 0.052136 | 0.002136 |
| Parquet registration | 0.000903 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.170816 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.037883 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 16.731692 | — | — | — |
| Other work inside `collect()` | 0.075223 | — | — | — |
| Public `collect()` | 16.806915 | 2.318495 | — | — |
| Arrow export | 0.222193 | 0.214507 | — | — |
| Execution through Arrow | 17.029108 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 17.066991 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 17.237807 | 2.863094 | 3.470457 | 3.330499 |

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
| TPC-H | 21 | 49.91% | 0.004218 | 8.350058 | 0.019115 | 0.001796 | 8.375188 |
| Joins | 24 | 20.46% | 0.003333 | 3.422744 | 0.013818 | 0.001435 | 3.441330 |
| Grouping | 24 | 12.34% | 0.007537 | 2.064834 | 0.013457 | 0.044976 | 2.130804 |
| Top-K | 9 | 6.65% | 0.001184 | 1.112879 | 0.006162 | 0.000754 | 1.120978 |
| Wide scans | 4 | 3.59% | 0.004829 | 0.600124 | 0.004401 | 0.045438 | 0.654793 |
| Distinct | 5 | 3.36% | 0.000657 | 0.561965 | 0.002612 | 0.000315 | 0.565548 |
| Sets | 2 | 2.09% | 0.000272 | 0.349990 | 0.001128 | 0.000127 | 0.351518 |
| Filters | 10 | 0.80% | 0.001491 | 0.133783 | 0.005372 | 0.000595 | 0.141241 |
| Lookups | 9 | 0.57% | 0.014210 | 0.096021 | 0.008620 | 0.126706 | 0.245557 |
| Windows | 1 | 0.23% | 0.000152 | 0.039294 | 0.000537 | 0.000051 | 0.040034 |
| **All common answers** | 109 | 100.00% | 0.037883 | 16.731692 | 0.075223 | 0.222193 | 17.066991 |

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
| TPC-H (21) | 8.375188 | 0.552114 | 0.697298 | 0.739641 |
| Standard (80) | 7.743532 | 1.686237 | 2.184582 | 1.813931 |
| Constrained (8) | 0.948272 | 0.302932 | 0.346990 | 0.393777 |

## Query families on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H (21) | 8.375188 | 0.552114 | 0.697298 | 0.739641 |
| Joins (24) | 3.441330 | 0.488573 | 0.541368 | 0.469454 |
| Grouping (24) | 2.130804 | 0.628147 | 0.714763 | 0.756354 |
| Top-K (9) | 1.120978 | 0.259313 | 0.410632 | 0.390498 |
| Wide scans (4) | 0.654793 | 0.245560 | 0.386887 | 0.254965 |
| Distinct (5) | 0.565548 | 0.062900 | 0.094539 | 0.057761 |
| Sets (2) | 0.351518 | 0.040427 | 0.061786 | 0.039111 |
| Lookups (9) | 0.245557 | 0.194148 | 0.226643 | 0.143170 |
| Filters (10) | 0.141241 | 0.065741 | 0.089436 | 0.086885 |
| Windows (1) | 0.040034 | 0.004359 | 0.005518 | 0.009512 |

## Original categories on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H query workload (21) | 8.375188 | 0.552114 | 0.697298 | 0.739641 |
| Join scale & fanout (16) | 2.939743 | 0.349980 | 0.400698 | 0.338066 |
| Distribution sensitivity (33) | 2.412783 | 0.697738 | 0.805437 | 0.632589 |
| Projection & width (12) | 1.510847 | 0.436603 | 0.714045 | 0.591200 |
| Constrained memory (8) | 0.948272 | 0.302932 | 0.346990 | 0.393777 |
| Event analytics mix (11) | 0.442789 | 0.102966 | 0.135910 | 0.143847 |
| Operational BI mix (8) | 0.437370 | 0.098949 | 0.128492 | 0.108228 |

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
| SQL through Arrow | 18.993151 | 17.942030 | -1.051121 |
| Including session setup | 19.163215 | 18.112845 | -1.050370 |

**Retain** on the SQL-through-Arrow total.
