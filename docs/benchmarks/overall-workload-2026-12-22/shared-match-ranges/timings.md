## ShardLoom by input on the same build

File preparation is separate. Only the full Parquet workflow determines retention.

| Clock in seconds, 111 calls | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014669 | 0.014730 | 0.015048 | 0.015035 |
| Context creation | 0.158513 | 0.159791 | 0.159574 | 0.159743 |
| Registration | 0.000903 | 0.000940 | 0.000911 | 0.000927 |
| Session setup | 0.174084 | 0.175461 | 0.175532 | 0.175705 |
| SQL declaration | 0.044225 | 0.045484 | 0.044887 | 0.044609 |
| Engine execution | 15.834497 | 22.056958 | 20.039308 | 14.833318 |
| Other work inside `collect()` | 0.080554 | 0.198129 | 0.072059 | 0.066347 |
| Public `collect()` | 15.915052 | 22.255087 | 20.111367 | 14.899665 |
| Arrow export | 0.277547 | 0.274666 | 0.274689 | 0.278606 |
| Execution through Arrow | 16.192598 | 22.529753 | 20.386056 | 15.178271 |
| **SQL through Arrow** | 16.236823 | 22.575238 | 20.430943 | 15.222880 |
| **With session setup** | 16.410907 | 22.750699 | 20.606474 | 15.398584 |

### Engine execution by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.096616 | 0.563899 | 0.663292 | 0.269976 |
| Filters | 10 | 0.134068 | 0.246649 | 0.187225 | 0.089222 |
| Grouping | 25 | 2.172234 | 3.165640 | 3.042484 | 2.256100 |
| Distinct | 5 | 0.578474 | 0.182186 | 0.686272 | 0.567886 |
| Top-K | 9 | 1.121019 | 1.421507 | 1.834686 | 0.862613 |
| Joins | 24 | 1.377349 | 3.332484 | 1.865562 | 1.275886 |
| Sets | 2 | 0.361675 | 0.161162 | 0.345022 | 0.290515 |
| Windows | 1 | 0.039596 | 0.094261 | 0.041117 | 0.041909 |
| Wide scans | 4 | 0.606111 | 0.001119 | 0.787129 | 0.438639 |
| TPC-H | 22 | 9.347356 | 12.888052 | 10.586519 | 8.740572 |

### SQL through Arrow by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.250621 | 0.733932 | 0.816233 | 0.425887 |
| Filters | 10 | 0.142026 | 0.262037 | 0.194494 | 0.096137 |
| Grouping | 25 | 2.241414 | 3.250303 | 3.108519 | 2.321981 |
| Distinct | 5 | 0.582129 | 0.189703 | 0.689689 | 0.571203 |
| Top-K | 9 | 1.129412 | 1.445678 | 1.841938 | 0.869099 |
| Joins | 24 | 1.397452 | 3.369390 | 1.883875 | 1.293882 |
| Sets | 2 | 0.363229 | 0.164116 | 0.346513 | 0.291919 |
| Windows | 1 | 0.040373 | 0.095746 | 0.041877 | 0.042625 |
| Wide scans | 4 | 0.662502 | 0.067032 | 0.842498 | 0.493307 |
| TPC-H | 22 | 9.427664 | 12.997301 | 10.665306 | 8.816839 |

## Matched answers on local inputs and saved competitors (109)

| Clock in seconds | ShardLoom Parquet | ShardLoom Direct Vortex | ShardLoom ORC | ShardLoom Arrow IPC | Polars Parquet | DuckDB Parquet | DataFusion Parquet |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Imports | 0.014669 | 0.014730 | 0.015048 | 0.015035 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.158513 | 0.159791 | 0.159574 | 0.159743 | 0.000368 | 0.052136 | 0.002136 |
| Registration | 0.000903 | 0.000940 | 0.000911 | 0.000927 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.174084 | 0.175461 | 0.175532 | 0.175705 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.039630 | 0.040607 | 0.039763 | 0.039677 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 15.006782 | 21.144592 | 19.122949 | 13.986338 | — | — | — |
| Other work inside `collect()` | 0.078457 | 0.193729 | 0.070107 | 0.064478 | — | — | — |
| Public `collect()` | 15.085239 | 21.338321 | 19.193056 | 14.050816 | 2.318495 | — | — |
| Arrow export | 0.229252 | 0.227393 | 0.227769 | 0.231850 | 0.214507 | — | — |
| Execution through Arrow | 15.314490 | 21.565714 | 19.420825 | 14.282666 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 15.354120 | 21.606322 | 19.460588 | 14.322344 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 15.528204 | 21.781783 | 19.636120 | 14.498048 | 2.863094 | 3.470457 | 3.330499 |

## Local Parquet timing on 109 common answers

| Clock in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014669 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.158513 | 0.000368 | 0.052136 | 0.002136 |
| Parquet registration | 0.000903 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.174084 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.039630 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 15.006782 | — | — | — |
| Other work inside `collect()` | 0.078457 | — | — | — |
| Public `collect()` | 15.085239 | 2.318495 | — | — |
| Arrow export | 0.229252 | 0.214507 | — | — |
| Execution through Arrow | 15.314490 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 15.354120 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 15.528204 | 2.863094 | 3.470457 | 3.330499 |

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
| TPC-H | 21 | 57.00% | 0.004424 | 8.553614 | 0.019657 | 0.001984 | 8.579679 |
| Grouping | 24 | 14.25% | 0.008159 | 2.138260 | 0.014281 | 0.045995 | 2.206696 |
| Joins | 24 | 9.18% | 0.003720 | 1.377349 | 0.014731 | 0.001654 | 1.397452 |
| Top-K | 9 | 7.47% | 0.001264 | 1.121019 | 0.006337 | 0.000792 | 1.129412 |
| Wide scans | 4 | 4.04% | 0.005039 | 0.606111 | 0.004650 | 0.046704 | 0.662502 |
| Distinct | 5 | 3.85% | 0.000663 | 0.578474 | 0.002648 | 0.000343 | 0.582129 |
| Sets | 2 | 2.41% | 0.000279 | 0.361675 | 0.001133 | 0.000142 | 0.363229 |
| Filters | 10 | 0.89% | 0.001574 | 0.134068 | 0.005733 | 0.000652 | 0.142026 |
| Lookups | 9 | 0.64% | 0.014359 | 0.096616 | 0.008726 | 0.130920 | 0.250621 |
| Windows | 1 | 0.26% | 0.000148 | 0.039596 | 0.000562 | 0.000067 | 0.040373 |
| **All common answers** | 109 | 100.00% | 0.039630 | 15.006782 | 0.078457 | 0.229252 | 15.354120 |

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
| TPC-H (21) | 8.579679 | 0.552114 | 0.697298 | 0.739641 |
| Standard (80) | 5.917806 | 1.686237 | 2.184582 | 1.813931 |
| Constrained (8) | 0.856636 | 0.302932 | 0.346990 | 0.393777 |

## Query families on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H (21) | 8.579679 | 0.552114 | 0.697298 | 0.739641 |
| Grouping (24) | 2.206696 | 0.628147 | 0.714763 | 0.756354 |
| Joins (24) | 1.397452 | 0.488573 | 0.541368 | 0.469454 |
| Top-K (9) | 1.129412 | 0.259313 | 0.410632 | 0.390498 |
| Wide scans (4) | 0.662502 | 0.245560 | 0.386887 | 0.254965 |
| Distinct (5) | 0.582129 | 0.062900 | 0.094539 | 0.057761 |
| Sets (2) | 0.363229 | 0.040427 | 0.061786 | 0.039111 |
| Lookups (9) | 0.250621 | 0.194148 | 0.226643 | 0.143170 |
| Filters (10) | 0.142026 | 0.065741 | 0.089436 | 0.086885 |
| Windows (1) | 0.040373 | 0.004359 | 0.005518 | 0.009512 |

## Original categories on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H query workload (21) | 8.579679 | 0.552114 | 0.697298 | 0.739641 |
| Distribution sensitivity (33) | 2.363970 | 0.697738 | 0.805437 | 0.632589 |
| Projection & width (12) | 1.525006 | 0.436603 | 0.714045 | 0.591200 |
| Join scale & fanout (16) | 1.135530 | 0.349980 | 0.400698 | 0.338066 |
| Constrained memory (8) | 0.856636 | 0.302932 | 0.346990 | 0.393777 |
| Operational BI mix (8) | 0.448012 | 0.098949 | 0.128492 | 0.108228 |
| Event analytics mix (11) | 0.445288 | 0.102966 | 0.135910 | 0.143847 |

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
| SQL through Arrow | 16.676712 | 16.236823 | -0.439889 |
| Including session setup | 16.846980 | 16.410907 | -0.436073 |

**Retain** on the SQL-through-Arrow total.
