## ShardLoom by input on the same build

File preparation is separate. Only the full Parquet workflow determines retention.

| Clock in seconds, 111 calls | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014675 | 0.014625 | 0.014699 | 0.014826 |
| Context creation | 0.156619 | 0.156664 | 0.156205 | 0.156674 |
| Registration | 0.000900 | 0.000888 | 0.000895 | 0.000890 |
| Session setup | 0.172194 | 0.172177 | 0.171799 | 0.172390 |
| SQL declaration | 0.043278 | 0.044619 | 0.042711 | 0.043088 |
| Engine execution | 5.429024 | 9.140384 | 7.612712 | 4.994501 |
| Other work inside `collect()` | 0.084217 | 0.205795 | 0.074117 | 0.068949 |
| Public `collect()` | 5.513241 | 9.346178 | 7.686829 | 5.063450 |
| Arrow export | 0.280821 | 0.276921 | 0.277044 | 0.281490 |
| Execution through Arrow | 5.794062 | 9.623099 | 7.963873 | 5.344940 |
| **SQL through Arrow** | 5.837340 | 9.667719 | 8.006584 | 5.388029 |
| **With session setup** | 6.009534 | 9.839896 | 8.178383 | 5.560419 |

### Engine execution by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.077164 | 0.481898 | 0.321255 | 0.197927 |
| Filters | 10 | 0.139897 | 0.278392 | 0.171111 | 0.092886 |
| Grouping | 25 | 0.756355 | 1.207892 | 1.152960 | 0.770578 |
| Distinct | 5 | 0.057385 | 0.088392 | 0.060374 | 0.038820 |
| Top-K | 9 | 0.329324 | 1.045681 | 0.958304 | 0.450957 |
| Joins | 24 | 1.274515 | 2.381790 | 1.504506 | 1.171790 |
| Sets | 2 | 0.050732 | 0.057785 | 0.047938 | 0.029600 |
| Windows | 1 | 0.012328 | 0.067895 | 0.013637 | 0.014804 |
| Wide scans | 4 | 0.516066 | 0.000731 | 0.693508 | 0.341511 |
| TPC-H | 22 | 2.215256 | 3.529926 | 2.689119 | 1.885628 |

### SQL through Arrow by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.237412 | 0.655778 | 0.476824 | 0.359101 |
| Filters | 10 | 0.147393 | 0.293563 | 0.177864 | 0.099533 |
| Grouping | 25 | 0.826985 | 1.295765 | 1.220341 | 0.836093 |
| Distinct | 5 | 0.060843 | 0.095529 | 0.063358 | 0.041825 |
| Top-K | 9 | 0.337368 | 1.070470 | 0.965055 | 0.456813 |
| Joins | 24 | 1.293788 | 2.417558 | 1.521702 | 1.188280 |
| Sets | 2 | 0.052275 | 0.060810 | 0.049270 | 0.031470 |
| Windows | 1 | 0.013051 | 0.069344 | 0.014298 | 0.015468 |
| Wide scans | 4 | 0.572526 | 0.067755 | 0.748556 | 0.397233 |
| TPC-H | 22 | 2.295698 | 3.641148 | 2.769317 | 1.962212 |

## Matched answers on local inputs and saved competitors (109)

| Clock in seconds | ShardLoom Parquet | ShardLoom Direct Vortex | ShardLoom ORC | ShardLoom Arrow IPC | Polars Parquet | DuckDB Parquet | DataFusion Parquet |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Imports | 0.014675 | 0.014625 | 0.014699 | 0.014826 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.156619 | 0.156664 | 0.156205 | 0.156674 | 0.000368 | 0.052136 | 0.002136 |
| Registration | 0.000900 | 0.000888 | 0.000895 | 0.000890 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.172194 | 0.172177 | 0.171799 | 0.172390 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.038253 | 0.039849 | 0.037991 | 0.038253 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 5.050113 | 8.609396 | 7.146143 | 4.625415 | — | — | — |
| Other work inside `collect()` | 0.081116 | 0.200403 | 0.071211 | 0.066151 | — | — | — |
| Public `collect()` | 5.131229 | 8.809799 | 7.217354 | 4.691566 | 2.318495 | — | — |
| Arrow export | 0.232623 | 0.227442 | 0.227673 | 0.233937 | 0.214507 | — | — |
| Execution through Arrow | 5.363852 | 9.037242 | 7.445027 | 4.925504 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 5.402105 | 9.077091 | 7.483018 | 4.963757 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 5.574298 | 9.249269 | 7.654817 | 5.136147 | 2.863094 | 3.470457 | 3.330499 |

## Local Parquet timing on 109 common answers

| Clock in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014675 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.156619 | 0.000368 | 0.052136 | 0.002136 |
| Parquet registration | 0.000900 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.172194 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.038253 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 5.050113 | — | — | — |
| Other work inside `collect()` | 0.081116 | — | — | — |
| Public `collect()` | 5.131229 | 2.318495 | — | — |
| Arrow export | 0.232623 | 0.214507 | — | — |
| Execution through Arrow | 5.363852 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 5.402105 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 5.574298 | 2.863094 | 3.470457 | 3.330499 |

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
| Selective joins and late payloads | 11 | 1.339807 | 0.332927 | 1.006880 | 32.4% |
| Direct joins, outer joins and fanout | 22 | 0.993682 | 0.429731 | 0.563951 | 18.1% |
| Repeated inputs and subqueries | 9 | 0.579767 | 0.192092 | 0.387675 | 12.5% |
| Wide scans | 4 | 0.572526 | 0.204993 | 0.367533 | 11.8% |
| Grouping and DISTINCT | 30 | 0.923524 | 0.638792 | 0.284732 | 9.2% |
| Lookups and filters | 19 | 0.384805 | 0.158682 | 0.226123 | 7.3% |
| Decimal and conditional reductions | 2 | 0.205299 | 0.032820 | 0.172479 | 5.5% |
| Top-K | 9 | 0.337368 | 0.263112 | 0.074257 | 2.4% |
| Sets | 2 | 0.052275 | 0.036130 | 0.016145 | 0.5% |
| Windows | 1 | 0.013051 | 0.004359 | 0.008692 | 0.3% |
| **All common answers** | 109 | 5.402105 | 2.293637 | 3.108467 | 100.0% |

## ShardLoom query time by family

Each statement appears once. Engine time covers prepared query execution, including
input reads, decoding, operators, output construction, validation and certification.
A join in a TPC-H statement stays in TPC-H. The rows group whole queries.
Share uses the common cohort’s total engine time. The four time components
add to SQL through Arrow before rounding. Session setup is separate.

| Query family | Cases | Engine share | SQL declaration, s | Engine, s | Other collect, s | Arrow, s | SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| TPC-H | 21 | 37.03% | 0.003954 | 1.869907 | 0.019019 | 0.001854 | 1.894734 |
| Joins | 24 | 25.24% | 0.003347 | 1.274515 | 0.014378 | 0.001549 | 1.293788 |
| Grouping | 24 | 14.31% | 0.007816 | 0.722794 | 0.014706 | 0.047398 | 0.792714 |
| Wide scans | 4 | 10.22% | 0.005036 | 0.516066 | 0.005506 | 0.045919 | 0.572526 |
| Top-K | 9 | 6.52% | 0.001130 | 0.329324 | 0.006146 | 0.000767 | 0.337368 |
| Filters | 10 | 2.77% | 0.001468 | 0.139897 | 0.005413 | 0.000615 | 0.147393 |
| Lookups | 9 | 1.53% | 0.014473 | 0.077164 | 0.011736 | 0.134040 | 0.237412 |
| Distinct | 5 | 1.14% | 0.000616 | 0.057385 | 0.002536 | 0.000305 | 0.060843 |
| Sets | 2 | 1.00% | 0.000270 | 0.050732 | 0.001147 | 0.000126 | 0.052275 |
| Windows | 1 | 0.24% | 0.000144 | 0.012328 | 0.000528 | 0.000051 | 0.013051 |
| **All common answers** | 109 | 100.00% | 0.038253 | 5.050113 | 0.081116 | 0.232623 | 5.402105 |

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
| Standard (80) | 3.164969 | 1.686237 | 2.184582 | 1.813931 |
| TPC-H (21) | 1.894734 | 0.552114 | 0.697298 | 0.739641 |
| Constrained (8) | 0.342401 | 0.302932 | 0.346990 | 0.393777 |

## Query families on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H (21) | 1.894734 | 0.552114 | 0.697298 | 0.739641 |
| Joins (24) | 1.293788 | 0.488573 | 0.541368 | 0.469454 |
| Grouping (24) | 0.792714 | 0.628147 | 0.714763 | 0.756354 |
| Wide scans (4) | 0.572526 | 0.245560 | 0.386887 | 0.254965 |
| Top-K (9) | 0.337368 | 0.259313 | 0.410632 | 0.390498 |
| Lookups (9) | 0.237412 | 0.194148 | 0.226643 | 0.143170 |
| Filters (10) | 0.147393 | 0.065741 | 0.089436 | 0.086885 |
| Distinct (5) | 0.060843 | 0.062900 | 0.094539 | 0.057761 |
| Sets (2) | 0.052275 | 0.040427 | 0.061786 | 0.039111 |
| Windows (1) | 0.013051 | 0.004359 | 0.005518 | 0.009512 |

## Original categories on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H query workload (21) | 1.894734 | 0.552114 | 0.697298 | 0.739641 |
| Join scale & fanout (16) | 1.040588 | 0.349980 | 0.400698 | 0.338066 |
| Distribution sensitivity (33) | 0.897778 | 0.697738 | 0.805437 | 0.632589 |
| Projection & width (12) | 0.747019 | 0.436603 | 0.714045 | 0.591200 |
| Constrained memory (8) | 0.342401 | 0.302932 | 0.346990 | 0.393777 |
| Event analytics mix (11) | 0.261709 | 0.102966 | 0.135910 | 0.143847 |
| Operational BI mix (8) | 0.217875 | 0.098949 | 0.128492 | 0.108228 |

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
| SQL through Arrow | 5.802033 | 5.837340 | 0.035308 |
| Including session setup | 5.973665 | 6.009534 | 0.035869 |

**Drop** on the SQL-through-Arrow total.
