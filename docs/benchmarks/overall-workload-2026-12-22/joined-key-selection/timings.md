## ShardLoom by input on the same build

File preparation is separate. Only the full Parquet workflow determines retention.

| Clock in seconds, 111 calls | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014830 | 0.014744 | 0.014695 | 0.014706 |
| Context creation | 0.159121 | 0.155631 | 0.156336 | 0.158776 |
| Registration | 0.000909 | 0.000890 | 0.000891 | 0.000914 |
| Session setup | 0.174860 | 0.171265 | 0.171923 | 0.174396 |
| SQL declaration | 0.042795 | 0.044056 | 0.042298 | 0.042725 |
| Engine execution | 9.170433 | 15.369173 | 13.356127 | 8.590065 |
| Other work inside `collect()` | 0.077542 | 0.192057 | 0.067116 | 0.061796 |
| Public `collect()` | 9.247976 | 15.561229 | 13.423243 | 8.651861 |
| Arrow export | 0.272921 | 0.268701 | 0.272121 | 0.271893 |
| Execution through Arrow | 9.520897 | 15.829930 | 13.695364 | 8.923754 |
| **SQL through Arrow** | 9.563692 | 15.873986 | 13.737662 | 8.966478 |
| **With session setup** | 9.738552 | 16.045251 | 13.909585 | 9.140875 |

### Engine execution by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.099177 | 0.552985 | 0.655550 | 0.260541 |
| Filters | 10 | 0.135454 | 0.241806 | 0.185265 | 0.085772 |
| Grouping | 25 | 1.173024 | 1.966544 | 1.644406 | 1.149796 |
| Distinct | 5 | 0.169665 | 0.183842 | 0.209159 | 0.154999 |
| Top-K | 9 | 0.560176 | 1.377442 | 1.786030 | 0.798531 |
| Joins | 24 | 1.421056 | 3.261965 | 1.845374 | 1.262697 |
| Sets | 2 | 0.147533 | 0.154663 | 0.137233 | 0.089714 |
| Windows | 1 | 0.040423 | 0.094286 | 0.040799 | 0.045020 |
| Wide scans | 4 | 0.595317 | 0.001035 | 0.776930 | 0.445542 |
| TPC-H | 22 | 4.828608 | 7.534604 | 6.075382 | 4.297452 |

### SQL through Arrow by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.251178 | 0.717798 | 0.804671 | 0.408971 |
| Filters | 10 | 0.142972 | 0.256547 | 0.191839 | 0.092332 |
| Grouping | 25 | 1.239728 | 2.049570 | 1.708482 | 1.213807 |
| Distinct | 5 | 0.173135 | 0.191142 | 0.212195 | 0.157988 |
| Top-K | 9 | 0.568057 | 1.400852 | 1.792541 | 0.804419 |
| Joins | 24 | 1.440110 | 3.297643 | 1.862222 | 1.278923 |
| Sets | 2 | 0.149053 | 0.157475 | 0.138566 | 0.090984 |
| Windows | 1 | 0.041156 | 0.095702 | 0.041442 | 0.045667 |
| Wide scans | 4 | 0.649562 | 0.064524 | 0.830797 | 0.498481 |
| TPC-H | 22 | 4.908740 | 7.642731 | 6.154905 | 4.374907 |

## Matched answers on local inputs and saved competitors (109)

| Clock in seconds | ShardLoom Parquet | ShardLoom Direct Vortex | ShardLoom ORC | ShardLoom Arrow IPC | Polars Parquet | DuckDB Parquet | DataFusion Parquet |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Imports | 0.014830 | 0.014744 | 0.014695 | 0.014706 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.159121 | 0.155631 | 0.156336 | 0.158776 | 0.000368 | 0.052136 | 0.002136 |
| Registration | 0.000909 | 0.000890 | 0.000891 | 0.000914 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.174860 | 0.171265 | 0.171923 | 0.174396 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.037628 | 0.039394 | 0.037605 | 0.037783 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 8.763711 | 14.838008 | 12.860689 | 8.180752 | — | — | — |
| Other work inside `collect()` | 0.075363 | 0.187829 | 0.065230 | 0.059919 | — | — | — |
| Public `collect()` | 8.839074 | 15.025837 | 12.925919 | 8.240671 | 2.318495 | — | — |
| Arrow export | 0.223925 | 0.220670 | 0.222286 | 0.222307 | 0.214507 | — | — |
| Execution through Arrow | 9.062998 | 15.246507 | 13.148205 | 8.462978 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 9.100626 | 15.285900 | 13.185810 | 8.500761 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 9.275486 | 15.457165 | 13.357733 | 8.675157 | 2.863094 | 3.470457 | 3.330499 |

## Local Parquet timing on 109 common answers

| Clock in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014830 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.159121 | 0.000368 | 0.052136 | 0.002136 |
| Parquet registration | 0.000909 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.174860 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.037628 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 8.763711 | — | — | — |
| Other work inside `collect()` | 0.075363 | — | — | — |
| Public `collect()` | 8.839074 | 2.318495 | — | — |
| Arrow export | 0.223925 | 0.214507 | — | — |
| Execution through Arrow | 9.062998 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 9.100626 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 9.275486 | 2.863094 | 3.470457 | 3.330499 |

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
| Selective joins and late payloads | 11 | 2.388331 | 0.332927 | 2.055404 | 30.2% |
| Repeated inputs and subqueries | 9 | 1.966145 | 0.192092 | 1.774053 | 26.1% |
| Grouping and DISTINCT | 30 | 1.462368 | 0.638792 | 0.823576 | 12.1% |
| Direct joins, outer joins and fanout | 22 | 1.180063 | 0.429731 | 0.750332 | 11.0% |
| Wide scans | 4 | 0.649562 | 0.204993 | 0.444569 | 6.5% |
| Top-K | 9 | 0.568057 | 0.263112 | 0.304946 | 4.5% |
| Decimal and conditional reductions | 2 | 0.301741 | 0.032820 | 0.268921 | 4.0% |
| Lookups and filters | 19 | 0.394150 | 0.158682 | 0.235468 | 3.5% |
| Sets | 2 | 0.149053 | 0.036130 | 0.112923 | 1.7% |
| Windows | 1 | 0.041156 | 0.004359 | 0.036797 | 0.5% |
| **All common answers** | 109 | 9.100626 | 2.293637 | 6.806989 | 100.0% |

## ShardLoom query time by family

Each statement appears once. Engine time covers prepared query execution, including
input reads, decoding, operators, output construction, validation and certification.
A join in a TPC-H statement stays in TPC-H. The rows group whole queries.
Share uses the common cohort’s total engine time. The four time components
add to SQL through Arrow before rounding. Session setup is separate.

| Query family | Cases | Engine share | SQL declaration, s | Engine, s | Other collect, s | Arrow, s | SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| TPC-H | 21 | 50.84% | 0.003970 | 4.455271 | 0.018774 | 0.001771 | 4.479786 |
| Joins | 24 | 16.22% | 0.003350 | 1.421056 | 0.014170 | 0.001535 | 1.440110 |
| Grouping | 24 | 13.00% | 0.007639 | 1.139639 | 0.013632 | 0.044706 | 1.205616 |
| Wide scans | 4 | 6.79% | 0.004939 | 0.595317 | 0.004410 | 0.044896 | 0.649562 |
| Top-K | 9 | 6.39% | 0.001139 | 0.560176 | 0.006038 | 0.000704 | 0.568057 |
| Distinct | 5 | 1.94% | 0.000611 | 0.169665 | 0.002553 | 0.000306 | 0.173135 |
| Sets | 2 | 1.68% | 0.000268 | 0.147533 | 0.001121 | 0.000133 | 0.149053 |
| Filters | 10 | 1.55% | 0.001484 | 0.135454 | 0.005407 | 0.000626 | 0.142972 |
| Lookups | 9 | 1.13% | 0.014087 | 0.099177 | 0.008716 | 0.129198 | 0.251178 |
| Windows | 1 | 0.46% | 0.000142 | 0.040423 | 0.000541 | 0.000050 | 0.041156 |
| **All common answers** | 109 | 100.00% | 0.037628 | 8.763711 | 0.075363 | 0.223925 | 9.100626 |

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
| TPC-H (21) | 4.479786 | 0.552114 | 0.697298 | 0.739641 |
| Standard (80) | 4.132892 | 1.686237 | 2.184582 | 1.813931 |
| Constrained (8) | 0.487948 | 0.302932 | 0.346990 | 0.393777 |

## Query families on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H (21) | 4.479786 | 0.552114 | 0.697298 | 0.739641 |
| Joins (24) | 1.440110 | 0.488573 | 0.541368 | 0.469454 |
| Grouping (24) | 1.205616 | 0.628147 | 0.714763 | 0.756354 |
| Wide scans (4) | 0.649562 | 0.245560 | 0.386887 | 0.254965 |
| Top-K (9) | 0.568057 | 0.259313 | 0.410632 | 0.390498 |
| Lookups (9) | 0.251178 | 0.194148 | 0.226643 | 0.143170 |
| Distinct (5) | 0.173135 | 0.062900 | 0.094539 | 0.057761 |
| Sets (2) | 0.149053 | 0.040427 | 0.061786 | 0.039111 |
| Filters (10) | 0.142972 | 0.065741 | 0.089436 | 0.086885 |
| Windows (1) | 0.041156 | 0.004359 | 0.005518 | 0.009512 |

## Original categories on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H query workload (21) | 4.479786 | 0.552114 | 0.697298 | 0.739641 |
| Distribution sensitivity (33) | 1.314003 | 0.697738 | 0.805437 | 0.632589 |
| Join scale & fanout (16) | 1.180811 | 0.349980 | 0.400698 | 0.338066 |
| Projection & width (12) | 0.957325 | 0.436603 | 0.714045 | 0.591200 |
| Constrained memory (8) | 0.487948 | 0.302932 | 0.346990 | 0.393777 |
| Event analytics mix (11) | 0.356566 | 0.102966 | 0.135910 | 0.143847 |
| Operational BI mix (8) | 0.324186 | 0.098949 | 0.128492 | 0.108228 |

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
| SQL through Arrow | 9.552010 | 9.563692 | 0.011683 |
| Including session setup | 9.725373 | 9.738552 | 0.013180 |

**Drop** on the SQL-through-Arrow total.
