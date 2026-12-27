## ShardLoom by input on the same build

File preparation is separate. Only the full Parquet workflow determines retention.

| Clock in seconds, 111 calls | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014671 | 0.014593 | 0.014456 | 0.014598 |
| Context creation | 0.158080 | 0.156612 | 0.156273 | 0.157975 |
| Registration | 0.000909 | 0.000900 | 0.000898 | 0.000895 |
| Session setup | 0.173661 | 0.172106 | 0.171628 | 0.173468 |
| SQL declaration | 0.042545 | 0.043639 | 0.042332 | 0.042606 |
| Engine execution | 7.077431 | 12.069417 | 10.508607 | 6.730806 |
| Other work inside `collect()` | 0.077223 | 0.191614 | 0.067673 | 0.062066 |
| Public `collect()` | 7.154654 | 12.261031 | 10.576281 | 6.792871 |
| Arrow export | 0.276142 | 0.270821 | 0.274766 | 0.277128 |
| Execution through Arrow | 7.430796 | 12.531852 | 10.851046 | 7.069999 |
| **SQL through Arrow** | 7.473341 | 12.575491 | 10.893379 | 7.112606 |
| **With session setup** | 7.647002 | 12.747596 | 11.065007 | 7.286074 |

### Engine execution by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.096963 | 0.556176 | 0.650738 | 0.248051 |
| Filters | 10 | 0.134981 | 0.258150 | 0.192973 | 0.090671 |
| Grouping | 25 | 1.181777 | 1.958582 | 1.636020 | 1.160452 |
| Distinct | 5 | 0.168815 | 0.183794 | 0.201573 | 0.154918 |
| Top-K | 9 | 0.427838 | 1.323040 | 1.314462 | 0.721743 |
| Joins | 24 | 1.327952 | 3.371434 | 1.827820 | 1.272287 |
| Sets | 2 | 0.144212 | 0.154399 | 0.138158 | 0.090975 |
| Windows | 1 | 0.039443 | 0.094616 | 0.040647 | 0.040861 |
| Wide scans | 4 | 0.606068 | 0.001065 | 0.778674 | 0.442098 |
| TPC-H | 22 | 2.949381 | 4.168160 | 3.727543 | 2.508750 |

### SQL through Arrow by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.250240 | 0.723834 | 0.801969 | 0.400475 |
| Filters | 10 | 0.142366 | 0.272915 | 0.199675 | 0.097205 |
| Grouping | 25 | 1.249857 | 2.040864 | 1.700504 | 1.224613 |
| Distinct | 5 | 0.172270 | 0.191175 | 0.204661 | 0.157978 |
| Top-K | 9 | 0.435781 | 1.346467 | 1.321259 | 0.727699 |
| Joins | 24 | 1.347024 | 3.406897 | 1.844784 | 1.288588 |
| Sets | 2 | 0.145659 | 0.157189 | 0.139511 | 0.092241 |
| Windows | 1 | 0.040162 | 0.095990 | 0.041300 | 0.041471 |
| Wide scans | 4 | 0.661538 | 0.064481 | 0.832403 | 0.496155 |
| TPC-H | 22 | 3.028444 | 4.275679 | 3.807313 | 2.586182 |

## Matched answers on local inputs and saved competitors (109)

| Clock in seconds | ShardLoom Parquet | ShardLoom Direct Vortex | ShardLoom ORC | ShardLoom Arrow IPC | Polars Parquet | DuckDB Parquet | DataFusion Parquet |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Imports | 0.014671 | 0.014593 | 0.014456 | 0.014598 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.158080 | 0.156612 | 0.156273 | 0.157975 | 0.000368 | 0.052136 | 0.002136 |
| Registration | 0.000909 | 0.000900 | 0.000898 | 0.000895 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.173661 | 0.172106 | 0.171628 | 0.173468 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.037767 | 0.038959 | 0.037644 | 0.037842 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 6.673463 | 11.538911 | 10.019348 | 6.321005 | — | — | — |
| Other work inside `collect()` | 0.075172 | 0.187400 | 0.065791 | 0.060285 | — | — | — |
| Public `collect()` | 6.748635 | 11.726311 | 10.085139 | 6.381290 | 2.318495 | — | — |
| Arrow export | 0.227779 | 0.222935 | 0.224680 | 0.227552 | 0.214507 | — | — |
| Execution through Arrow | 6.976414 | 11.949246 | 10.309819 | 6.608842 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 7.014181 | 11.988205 | 10.347463 | 6.646684 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 7.187842 | 12.160310 | 10.519091 | 6.820152 | 2.863094 | 3.470457 | 3.330499 |

## Local Parquet timing on 109 common answers

| Clock in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014671 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.158080 | 0.000368 | 0.052136 | 0.002136 |
| Parquet registration | 0.000909 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.173661 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.037767 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 6.673463 | — | — | — |
| Other work inside `collect()` | 0.075172 | — | — | — |
| Public `collect()` | 6.748635 | 2.318495 | — | — |
| Arrow export | 0.227779 | 0.214507 | — | — |
| Execution through Arrow | 6.976414 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 7.014181 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 7.187842 | 2.863094 | 3.470457 | 3.330499 |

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
| Selective joins and late payloads | 11 | 1.730225 | 0.332927 | 1.397298 | 29.6% |
| Grouping and DISTINCT | 30 | 1.470112 | 0.638792 | 0.831321 | 17.6% |
| Repeated inputs and subqueries | 9 | 0.859978 | 0.192092 | 0.667886 | 14.1% |
| Direct joins, outer joins and fanout | 22 | 1.054250 | 0.429731 | 0.624519 | 13.2% |
| Wide scans | 4 | 0.661538 | 0.204993 | 0.456545 | 9.7% |
| Lookups and filters | 19 | 0.392606 | 0.158682 | 0.233924 | 5.0% |
| Decimal and conditional reductions | 2 | 0.223870 | 0.032820 | 0.191051 | 4.0% |
| Top-K | 9 | 0.435781 | 0.263112 | 0.172669 | 3.7% |
| Sets | 2 | 0.145659 | 0.036130 | 0.109528 | 2.3% |
| Windows | 1 | 0.040162 | 0.004359 | 0.035803 | 0.8% |
| **All common answers** | 109 | 7.014181 | 2.293637 | 4.720544 | 100.0% |

## ShardLoom query time by family

Each statement appears once. Engine time covers prepared query execution, including
input reads, decoding, operators, output construction, validation and certification.
A join in a TPC-H statement stays in TPC-H. The rows group whole queries.
Share uses the common cohort’s total engine time. The four time components
add to SQL through Arrow before rounding. Session setup is separate.

| Query family | Cases | Engine share | SQL declaration, s | Engine, s | Other collect, s | Arrow, s | SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| TPC-H | 21 | 38.65% | 0.003958 | 2.579253 | 0.018883 | 0.001755 | 2.603849 |
| Joins | 24 | 19.90% | 0.003322 | 1.327952 | 0.014210 | 0.001540 | 1.347024 |
| Grouping | 24 | 17.20% | 0.007604 | 1.147937 | 0.013454 | 0.046297 | 1.215292 |
| Wide scans | 4 | 9.08% | 0.004958 | 0.606068 | 0.004494 | 0.046018 | 0.661538 |
| Top-K | 9 | 6.41% | 0.001123 | 0.427838 | 0.006085 | 0.000735 | 0.435781 |
| Distinct | 5 | 2.53% | 0.000626 | 0.168815 | 0.002532 | 0.000299 | 0.172270 |
| Sets | 2 | 2.16% | 0.000269 | 0.144212 | 0.001055 | 0.000122 | 0.145659 |
| Filters | 10 | 2.02% | 0.001431 | 0.134981 | 0.005332 | 0.000621 | 0.142366 |
| Lookups | 9 | 1.45% | 0.014339 | 0.096963 | 0.008601 | 0.130338 | 0.250240 |
| Windows | 1 | 0.59% | 0.000138 | 0.039443 | 0.000527 | 0.000053 | 0.040162 |
| **All common answers** | 109 | 100.00% | 0.037767 | 6.673463 | 0.075172 | 0.227779 | 7.014181 |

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
| Standard (80) | 3.918648 | 1.686237 | 2.184582 | 1.813931 |
| TPC-H (21) | 2.603849 | 0.552114 | 0.697298 | 0.739641 |
| Constrained (8) | 0.491685 | 0.302932 | 0.346990 | 0.393777 |

## Query families on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H (21) | 2.603849 | 0.552114 | 0.697298 | 0.739641 |
| Joins (24) | 1.347024 | 0.488573 | 0.541368 | 0.469454 |
| Grouping (24) | 1.215292 | 0.628147 | 0.714763 | 0.756354 |
| Wide scans (4) | 0.661538 | 0.245560 | 0.386887 | 0.254965 |
| Top-K (9) | 0.435781 | 0.259313 | 0.410632 | 0.390498 |
| Lookups (9) | 0.250240 | 0.194148 | 0.226643 | 0.143170 |
| Distinct (5) | 0.172270 | 0.062900 | 0.094539 | 0.057761 |
| Sets (2) | 0.145659 | 0.040427 | 0.061786 | 0.039111 |
| Filters (10) | 0.142366 | 0.065741 | 0.089436 | 0.086885 |
| Windows (1) | 0.040162 | 0.004359 | 0.005518 | 0.009512 |

## Original categories on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H query workload (21) | 2.603849 | 0.552114 | 0.697298 | 0.739641 |
| Distribution sensitivity (33) | 1.311657 | 0.697738 | 0.805437 | 0.632589 |
| Join scale & fanout (16) | 1.094040 | 0.349980 | 0.400698 | 0.338066 |
| Projection & width (12) | 0.836841 | 0.436603 | 0.714045 | 0.591200 |
| Constrained memory (8) | 0.491685 | 0.302932 | 0.346990 | 0.393777 |
| Event analytics mix (11) | 0.355403 | 0.102966 | 0.135910 | 0.143847 |
| Operational BI mix (8) | 0.320705 | 0.098949 | 0.128492 | 0.108228 |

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
| SQL through Arrow | 7.584264 | 7.473341 | -0.110923 |
| Including session setup | 7.756582 | 7.647002 | -0.109580 |

**Retain** on the SQL-through-Arrow total.
