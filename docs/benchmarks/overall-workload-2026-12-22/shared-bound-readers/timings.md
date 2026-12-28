## ShardLoom by input on the same build

File preparation is separate. Only the full Parquet workflow determines retention.

| Clock in seconds, 111 calls | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014729 | 0.014659 | 0.014675 | 0.014877 |
| Context creation | 0.159457 | 0.156386 | 0.159464 | 0.160977 |
| Registration | 0.000904 | 0.000898 | 0.000895 | 0.000910 |
| Session setup | 0.175089 | 0.171943 | 0.175035 | 0.176764 |
| SQL declaration | 0.043355 | 0.044179 | 0.043849 | 0.042612 |
| Engine execution | 5.457343 | 10.070695 | 7.837352 | 5.152220 |
| Other work inside `collect()` | 0.078618 | 0.194343 | 0.070521 | 0.063618 |
| Public `collect()` | 5.535961 | 10.265038 | 7.907873 | 5.215839 |
| Arrow export | 0.283846 | 0.277998 | 0.280083 | 0.291939 |
| Execution through Arrow | 5.819807 | 10.543036 | 8.187956 | 5.507777 |
| **SQL through Arrow** | 5.863162 | 10.587215 | 8.231805 | 5.550390 |
| **With session setup** | 6.038251 | 10.759158 | 8.406840 | 5.727154 |

### Engine execution by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.078882 | 0.446231 | 0.325187 | 0.217431 |
| Filters | 10 | 0.140474 | 0.242748 | 0.173660 | 0.086662 |
| Grouping | 25 | 0.756092 | 1.412430 | 1.189136 | 0.769918 |
| Distinct | 5 | 0.058261 | 0.120262 | 0.063300 | 0.036869 |
| Top-K | 9 | 0.330955 | 1.061324 | 1.054530 | 0.531998 |
| Joins | 24 | 1.277803 | 3.252492 | 1.548444 | 1.192641 |
| Sets | 2 | 0.050990 | 0.074687 | 0.051018 | 0.030529 |
| Windows | 1 | 0.012618 | 0.070960 | 0.013671 | 0.014703 |
| Wide scans | 4 | 0.511312 | 0.000728 | 0.698644 | 0.342952 |
| TPC-H | 22 | 2.239956 | 3.388833 | 2.719762 | 1.928520 |

### SQL through Arrow by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.235965 | 0.613814 | 0.482076 | 0.377947 |
| Filters | 10 | 0.148067 | 0.257701 | 0.180508 | 0.093055 |
| Grouping | 25 | 0.828319 | 1.500476 | 1.254785 | 0.838465 |
| Distinct | 5 | 0.061753 | 0.127217 | 0.066497 | 0.039868 |
| Top-K | 9 | 0.339013 | 1.084767 | 1.061840 | 0.538053 |
| Joins | 24 | 1.296934 | 3.288672 | 1.566049 | 1.209323 |
| Sets | 2 | 0.052530 | 0.077534 | 0.052385 | 0.032372 |
| Windows | 1 | 0.013392 | 0.072380 | 0.014329 | 0.015366 |
| Wide scans | 4 | 0.567186 | 0.064902 | 0.753292 | 0.401282 |
| TPC-H | 22 | 2.320002 | 3.499753 | 2.800044 | 2.004660 |

## Matched answers on local inputs and saved competitors (109)

| Clock in seconds | ShardLoom Parquet | ShardLoom Direct Vortex | ShardLoom ORC | ShardLoom Arrow IPC | Polars Parquet | DuckDB Parquet | DataFusion Parquet |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Imports | 0.014729 | 0.014659 | 0.014675 | 0.014877 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.159457 | 0.156386 | 0.159464 | 0.160977 | 0.000368 | 0.052136 | 0.002136 |
| Registration | 0.000904 | 0.000898 | 0.000895 | 0.000910 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.175089 | 0.171943 | 0.175035 | 0.176764 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.038206 | 0.039373 | 0.039098 | 0.037635 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 5.070315 | 9.566597 | 7.363973 | 4.772520 | — | — | — |
| Other work inside `collect()` | 0.076447 | 0.189948 | 0.068534 | 0.061713 | — | — | — |
| Public `collect()` | 5.146763 | 9.756545 | 7.432507 | 4.834233 | 2.318495 | — | — |
| Arrow export | 0.235276 | 0.228190 | 0.230092 | 0.244015 | 0.214507 | — | — |
| Execution through Arrow | 5.382039 | 9.984736 | 7.662599 | 5.078248 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 5.420245 | 10.024109 | 7.701697 | 5.115883 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 5.595335 | 10.196051 | 7.876732 | 5.292648 | 2.863094 | 3.470457 | 3.330499 |

## Local Parquet timing on 109 common answers

| Clock in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014729 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.159457 | 0.000368 | 0.052136 | 0.002136 |
| Parquet registration | 0.000904 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.175089 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.038206 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 5.070315 | — | — | — |
| Other work inside `collect()` | 0.076447 | — | — | — |
| Public `collect()` | 5.146763 | 2.318495 | — | — |
| Arrow export | 0.235276 | 0.214507 | — | — |
| Execution through Arrow | 5.382039 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 5.420245 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 5.595335 | 2.863094 | 3.470457 | 3.330499 |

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
| Selective joins and late payloads | 11 | 1.353338 | 0.332927 | 1.020411 | 32.6% |
| Direct joins, outer joins and fanout | 22 | 0.987828 | 0.429731 | 0.558097 | 17.8% |
| Repeated inputs and subqueries | 9 | 0.589539 | 0.192092 | 0.397447 | 12.7% |
| Wide scans | 4 | 0.567186 | 0.204993 | 0.362193 | 11.6% |
| Grouping and DISTINCT | 30 | 0.924395 | 0.638792 | 0.285603 | 9.1% |
| Lookups and filters | 19 | 0.384033 | 0.158682 | 0.225350 | 7.2% |
| Decimal and conditional reductions | 2 | 0.208991 | 0.032820 | 0.176172 | 5.6% |
| Top-K | 9 | 0.339013 | 0.263112 | 0.075902 | 2.4% |
| Sets | 2 | 0.052530 | 0.036130 | 0.016399 | 0.5% |
| Windows | 1 | 0.013392 | 0.004359 | 0.009033 | 0.3% |
| **All common answers** | 109 | 5.420245 | 2.293637 | 3.126608 | 100.0% |

## ShardLoom query time by family

Each statement appears once. Engine time covers prepared query execution, including
input reads, decoding, operators, output construction, validation and certification.
A join in a TPC-H statement stays in TPC-H. The rows group whole queries.
Share uses the common cohort’s total engine time. The four time components
add to SQL through Arrow before rounding. Session setup is separate.

| Query family | Cases | Engine share | SQL declaration, s | Engine, s | Other collect, s | Arrow, s | SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| TPC-H | 21 | 37.21% | 0.003953 | 1.886904 | 0.019089 | 0.001831 | 1.911776 |
| Joins | 24 | 25.20% | 0.003311 | 1.277803 | 0.014281 | 0.001539 | 1.296934 |
| Grouping | 24 | 14.24% | 0.007681 | 0.722117 | 0.013600 | 0.050229 | 0.793628 |
| Wide scans | 4 | 10.08% | 0.005043 | 0.511312 | 0.004592 | 0.046241 | 0.567186 |
| Top-K | 9 | 6.53% | 0.001134 | 0.330955 | 0.006184 | 0.000741 | 0.339013 |
| Filters | 10 | 2.77% | 0.001485 | 0.140474 | 0.005459 | 0.000648 | 0.148067 |
| Lookups | 9 | 1.56% | 0.014530 | 0.078882 | 0.008990 | 0.133564 | 0.235965 |
| Distinct | 5 | 1.15% | 0.000624 | 0.058261 | 0.002565 | 0.000303 | 0.061753 |
| Sets | 2 | 1.01% | 0.000289 | 0.050990 | 0.001129 | 0.000122 | 0.052530 |
| Windows | 1 | 0.25% | 0.000156 | 0.012618 | 0.000559 | 0.000059 | 0.013392 |
| **All common answers** | 109 | 100.00% | 0.038206 | 5.070315 | 0.076447 | 0.235276 | 5.420245 |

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
| Standard (80) | 3.164904 | 1.686237 | 2.184582 | 1.813931 |
| TPC-H (21) | 1.911776 | 0.552114 | 0.697298 | 0.739641 |
| Constrained (8) | 0.343565 | 0.302932 | 0.346990 | 0.393777 |

## Query families on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H (21) | 1.911776 | 0.552114 | 0.697298 | 0.739641 |
| Joins (24) | 1.296934 | 0.488573 | 0.541368 | 0.469454 |
| Grouping (24) | 0.793628 | 0.628147 | 0.714763 | 0.756354 |
| Wide scans (4) | 0.567186 | 0.245560 | 0.386887 | 0.254965 |
| Top-K (9) | 0.339013 | 0.259313 | 0.410632 | 0.390498 |
| Lookups (9) | 0.235965 | 0.194148 | 0.226643 | 0.143170 |
| Filters (10) | 0.148067 | 0.065741 | 0.089436 | 0.086885 |
| Distinct (5) | 0.061753 | 0.062900 | 0.094539 | 0.057761 |
| Sets (2) | 0.052530 | 0.040427 | 0.061786 | 0.039111 |
| Windows (1) | 0.013392 | 0.004359 | 0.005518 | 0.009512 |

## Original categories on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H query workload (21) | 1.911776 | 0.552114 | 0.697298 | 0.739641 |
| Join scale & fanout (16) | 1.041507 | 0.349980 | 0.400698 | 0.338066 |
| Distribution sensitivity (33) | 0.899707 | 0.697738 | 0.805437 | 0.632589 |
| Projection & width (12) | 0.742834 | 0.436603 | 0.714045 | 0.591200 |
| Constrained memory (8) | 0.343565 | 0.302932 | 0.346990 | 0.393777 |
| Event analytics mix (11) | 0.260935 | 0.102966 | 0.135910 | 0.143847 |
| Operational BI mix (8) | 0.219921 | 0.098949 | 0.128492 | 0.108228 |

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
| SQL through Arrow | 5.919993 | 5.863162 | -0.056831 |
| Including session setup | 6.093032 | 6.038251 | -0.054781 |

**Retain** on the SQL-through-Arrow total.
