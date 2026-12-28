## ShardLoom by input on the same build

File preparation is separate. Only the full Parquet workflow determines retention.

| Clock in seconds, 111 calls | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014392 | 0.014481 | 0.014662 | 0.014616 |
| Context creation | 0.154710 | 0.156547 | 0.156754 | 0.157586 |
| Registration | 0.000897 | 0.000893 | 0.000889 | 0.000902 |
| Session setup | 0.169999 | 0.171921 | 0.172305 | 0.173104 |
| SQL declaration | 0.042948 | 0.044599 | 0.042947 | 0.042968 |
| Engine execution | 5.279000 | 8.340890 | 7.469504 | 4.926132 |
| Other work inside `collect()` | 0.083762 | 0.205889 | 0.074671 | 0.069247 |
| Public `collect()` | 5.362762 | 8.546779 | 7.544174 | 4.995379 |
| Arrow export | 0.275829 | 0.274335 | 0.277399 | 0.284625 |
| Execution through Arrow | 5.638591 | 8.821114 | 7.821573 | 5.280003 |
| **SQL through Arrow** | 5.681539 | 8.865712 | 7.864520 | 5.322971 |
| **With session setup** | 5.851538 | 9.037634 | 8.036825 | 5.496075 |

### Engine execution by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.076331 | 0.471699 | 0.318074 | 0.213803 |
| Filters | 10 | 0.139090 | 0.276138 | 0.172152 | 0.091019 |
| Grouping | 25 | 0.746718 | 1.184565 | 1.147722 | 0.771155 |
| Distinct | 5 | 0.058270 | 0.088123 | 0.061211 | 0.038693 |
| Top-K | 9 | 0.325537 | 0.583893 | 0.940783 | 0.458630 |
| Joins | 24 | 1.257886 | 2.337149 | 1.515557 | 1.170391 |
| Sets | 2 | 0.050462 | 0.056147 | 0.048629 | 0.029167 |
| Windows | 1 | 0.011758 | 0.043308 | 0.013646 | 0.014285 |
| Wide scans | 4 | 0.506842 | 0.000714 | 0.687473 | 0.343367 |
| TPC-H | 22 | 2.106106 | 3.299156 | 2.564256 | 1.795619 |

### SQL through Arrow by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.230581 | 0.648420 | 0.473097 | 0.374626 |
| Filters | 10 | 0.146677 | 0.291092 | 0.178979 | 0.097636 |
| Grouping | 25 | 0.818628 | 1.271011 | 1.217162 | 0.841334 |
| Distinct | 5 | 0.061742 | 0.095338 | 0.064253 | 0.041606 |
| Top-K | 9 | 0.333530 | 0.608799 | 0.947575 | 0.464708 |
| Joins | 24 | 1.276951 | 2.373204 | 1.532833 | 1.187099 |
| Sets | 2 | 0.052013 | 0.059164 | 0.049946 | 0.031080 |
| Windows | 1 | 0.012490 | 0.044783 | 0.014304 | 0.014907 |
| Wide scans | 4 | 0.562654 | 0.066367 | 0.743452 | 0.397918 |
| TPC-H | 22 | 2.186273 | 3.407534 | 2.642920 | 1.872057 |

## Matched answers on local inputs and saved competitors (109)

| Clock in seconds | ShardLoom Parquet | ShardLoom Direct Vortex | ShardLoom ORC | ShardLoom Arrow IPC | Polars Parquet | DuckDB Parquet | DataFusion Parquet |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Imports | 0.014392 | 0.014481 | 0.014662 | 0.014616 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.154710 | 0.156547 | 0.156754 | 0.157586 | 0.000368 | 0.052136 | 0.002136 |
| Registration | 0.000897 | 0.000893 | 0.000889 | 0.000902 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.169999 | 0.171921 | 0.172305 | 0.173104 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.037970 | 0.039834 | 0.038134 | 0.038190 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 4.901309 | 7.817757 | 7.010639 | 4.557302 | — | — | — |
| Other work inside `collect()` | 0.080685 | 0.200428 | 0.071765 | 0.066454 | — | — | — |
| Public `collect()` | 4.981994 | 8.018185 | 7.082405 | 4.623756 | 2.318495 | — | — |
| Arrow export | 0.228052 | 0.227805 | 0.229901 | 0.237179 | 0.214507 | — | — |
| Execution through Arrow | 5.210046 | 8.245990 | 7.312306 | 4.860934 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 5.248016 | 8.285824 | 7.350439 | 4.899124 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 5.418015 | 8.457745 | 7.522744 | 5.072228 | 2.863094 | 3.470457 | 3.330499 |

## Local Parquet timing on 109 common answers

| Clock in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014392 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.154710 | 0.000368 | 0.052136 | 0.002136 |
| Parquet registration | 0.000897 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.169999 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.037970 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 4.901309 | — | — | — |
| Other work inside `collect()` | 0.080685 | — | — | — |
| Public `collect()` | 4.981994 | 2.318495 | — | — |
| Arrow export | 0.228052 | 0.214507 | — | — |
| Execution through Arrow | 5.210046 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 5.248016 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 5.418015 | 2.863094 | 3.470457 | 3.330499 |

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
| Selective joins and late payloads | 11 | 1.293068 | 0.332927 | 0.960141 | 32.5% |
| Direct joins, outer joins and fanout | 22 | 0.984850 | 0.429731 | 0.555119 | 18.8% |
| Wide scans | 4 | 0.562654 | 0.204993 | 0.357661 | 12.1% |
| Repeated inputs and subqueries | 9 | 0.527034 | 0.192092 | 0.334941 | 11.3% |
| Grouping and DISTINCT | 30 | 0.904064 | 0.638792 | 0.265272 | 9.0% |
| Lookups and filters | 19 | 0.377257 | 0.158682 | 0.218575 | 7.4% |
| Decimal and conditional reductions | 2 | 0.201056 | 0.032820 | 0.168236 | 5.7% |
| Top-K | 9 | 0.333530 | 0.263112 | 0.070419 | 2.4% |
| Sets | 2 | 0.052013 | 0.036130 | 0.015882 | 0.5% |
| Windows | 1 | 0.012490 | 0.004359 | 0.008131 | 0.3% |
| **All common answers** | 109 | 5.248016 | 2.293637 | 2.954379 | 100.0% |

## ShardLoom query time by family

Each statement appears once. Engine time covers prepared query execution, including
input reads, decoding, operators, output construction, validation and certification.
A join in a TPC-H statement stays in TPC-H. The rows group whole queries.
Share uses the common cohort’s total engine time. The four time components
add to SQL through Arrow before rounding. Session setup is separate.

| Query family | Cases | Engine share | SQL declaration, s | Engine, s | Other collect, s | Arrow, s | SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| TPC-H | 21 | 35.95% | 0.004066 | 1.761916 | 0.019127 | 0.001846 | 1.786955 |
| Joins | 24 | 25.66% | 0.003340 | 1.257886 | 0.014177 | 0.001547 | 1.276951 |
| Grouping | 24 | 14.55% | 0.007691 | 0.713217 | 0.014653 | 0.048862 | 0.784423 |
| Wide scans | 4 | 10.34% | 0.004972 | 0.506842 | 0.005434 | 0.045407 | 0.562654 |
| Top-K | 9 | 6.64% | 0.001112 | 0.325537 | 0.006107 | 0.000775 | 0.333530 |
| Filters | 10 | 2.84% | 0.001482 | 0.139090 | 0.005486 | 0.000619 | 0.146677 |
| Lookups | 9 | 1.56% | 0.014255 | 0.076331 | 0.011481 | 0.128514 | 0.230581 |
| Distinct | 5 | 1.19% | 0.000623 | 0.058270 | 0.002546 | 0.000303 | 0.061742 |
| Sets | 2 | 1.03% | 0.000285 | 0.050462 | 0.001143 | 0.000123 | 0.052013 |
| Windows | 1 | 0.24% | 0.000143 | 0.011758 | 0.000533 | 0.000056 | 0.012490 |
| **All common answers** | 109 | 100.00% | 0.037970 | 4.901309 | 0.080685 | 0.228052 | 5.248016 |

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
| Standard (80) | 3.119345 | 1.686237 | 2.184582 | 1.813931 |
| TPC-H (21) | 1.786955 | 0.552114 | 0.697298 | 0.739641 |
| Constrained (8) | 0.341716 | 0.302932 | 0.346990 | 0.393777 |

## Query families on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H (21) | 1.786955 | 0.552114 | 0.697298 | 0.739641 |
| Joins (24) | 1.276951 | 0.488573 | 0.541368 | 0.469454 |
| Grouping (24) | 0.784423 | 0.628147 | 0.714763 | 0.756354 |
| Wide scans (4) | 0.562654 | 0.245560 | 0.386887 | 0.254965 |
| Top-K (9) | 0.333530 | 0.259313 | 0.410632 | 0.390498 |
| Lookups (9) | 0.230581 | 0.194148 | 0.226643 | 0.143170 |
| Filters (10) | 0.146677 | 0.065741 | 0.089436 | 0.086885 |
| Distinct (5) | 0.061742 | 0.062900 | 0.094539 | 0.057761 |
| Sets (2) | 0.052013 | 0.040427 | 0.061786 | 0.039111 |
| Windows (1) | 0.012490 | 0.004359 | 0.005518 | 0.009512 |

## Original categories on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H query workload (21) | 1.786955 | 0.552114 | 0.697298 | 0.739641 |
| Join scale & fanout (16) | 1.025001 | 0.349980 | 0.400698 | 0.338066 |
| Distribution sensitivity (33) | 0.882895 | 0.697738 | 0.805437 | 0.632589 |
| Projection & width (12) | 0.735543 | 0.436603 | 0.714045 | 0.591200 |
| Constrained memory (8) | 0.341716 | 0.302932 | 0.346990 | 0.393777 |
| Event analytics mix (11) | 0.258917 | 0.102966 | 0.135910 | 0.143847 |
| Operational BI mix (8) | 0.216989 | 0.098949 | 0.128492 | 0.108228 |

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
| SQL through Arrow | 5.668800 | 5.681539 | 0.012739 |
| Including session setup | 5.839272 | 5.851538 | 0.012266 |

**Drop** on the SQL-through-Arrow total.
