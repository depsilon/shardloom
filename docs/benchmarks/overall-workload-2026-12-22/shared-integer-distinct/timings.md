## ShardLoom by input on the same build

File preparation is separate. Only the full Parquet workflow determines retention.

| Clock in seconds, 111 calls | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.015156 | 0.014932 | 0.014764 | 0.014677 |
| Context creation | 0.162728 | 0.160930 | 0.159016 | 0.158583 |
| Registration | 0.000959 | 0.000927 | 0.000971 | 0.000908 |
| Session setup | 0.178843 | 0.176788 | 0.174751 | 0.174168 |
| SQL declaration | 0.044661 | 0.045793 | 0.043652 | 0.042374 |
| Engine execution | 5.854211 | 10.653668 | 8.191542 | 5.394036 |
| Other work inside `collect()` | 0.082019 | 0.199289 | 0.071254 | 0.062538 |
| Public `collect()` | 5.936230 | 10.852957 | 8.262796 | 5.456574 |
| Arrow export | 0.291507 | 0.286565 | 0.281510 | 0.277964 |
| Execution through Arrow | 6.227737 | 11.139521 | 8.544307 | 5.734538 |
| **SQL through Arrow** | 6.272399 | 11.185314 | 8.587958 | 5.776912 |
| **With session setup** | 6.451242 | 11.362102 | 8.762709 | 5.951080 |

### Engine execution by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.080445 | 0.451277 | 0.324145 | 0.213465 |
| Filters | 10 | 0.145262 | 0.244819 | 0.173022 | 0.086039 |
| Grouping | 25 | 0.906303 | 1.694458 | 1.356171 | 0.903156 |
| Distinct | 5 | 0.066243 | 0.146400 | 0.072433 | 0.044813 |
| Top-K | 9 | 0.351413 | 1.132511 | 1.067931 | 0.538911 |
| Joins | 24 | 1.296309 | 3.231028 | 1.537551 | 1.164877 |
| Sets | 2 | 0.051926 | 0.075970 | 0.051284 | 0.029833 |
| Windows | 1 | 0.012130 | 0.068205 | 0.014177 | 0.014958 |
| Wide scans | 4 | 0.626028 | 0.000742 | 0.777872 | 0.436407 |
| TPC-H | 22 | 2.318153 | 3.608258 | 2.816957 | 1.961577 |

### SQL through Arrow by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.242325 | 0.623851 | 0.477824 | 0.365212 |
| Filters | 10 | 0.153227 | 0.260063 | 0.180065 | 0.092498 |
| Grouping | 25 | 0.975979 | 1.785446 | 1.422887 | 0.970273 |
| Distinct | 5 | 0.070064 | 0.153689 | 0.075596 | 0.047785 |
| Top-K | 9 | 0.359915 | 1.156651 | 1.075000 | 0.544940 |
| Joins | 24 | 1.316714 | 3.268259 | 1.556034 | 1.181348 |
| Sets | 2 | 0.053619 | 0.078895 | 0.052705 | 0.031708 |
| Windows | 1 | 0.012948 | 0.069643 | 0.015017 | 0.015604 |
| Wide scans | 4 | 0.682860 | 0.066349 | 0.834088 | 0.490747 |
| TPC-H | 22 | 2.404747 | 3.722468 | 2.898741 | 2.036797 |

## Matched answers on local inputs and saved competitors (109)

| Clock in seconds | ShardLoom Parquet | ShardLoom Direct Vortex | ShardLoom ORC | ShardLoom Arrow IPC | Polars Parquet | DuckDB Parquet | DataFusion Parquet |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Imports | 0.015156 | 0.014932 | 0.014764 | 0.014677 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.162728 | 0.160930 | 0.159016 | 0.158583 | 0.000368 | 0.052136 | 0.002136 |
| Registration | 0.000959 | 0.000927 | 0.000971 | 0.000908 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.178843 | 0.176788 | 0.174751 | 0.174168 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.039850 | 0.040943 | 0.038905 | 0.037441 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 5.457990 | 10.130089 | 7.719299 | 5.015158 | — | — | — |
| Other work inside `collect()` | 0.079866 | 0.194870 | 0.069329 | 0.060712 | — | — | — |
| Public `collect()` | 5.537856 | 10.324959 | 7.788628 | 5.075870 | 2.318495 | — | — |
| Arrow export | 0.237400 | 0.234912 | 0.229996 | 0.230339 | 0.214507 | — | — |
| Execution through Arrow | 5.775256 | 10.559870 | 8.018624 | 5.306210 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 5.815106 | 10.600814 | 8.057528 | 5.343651 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 5.993949 | 10.777602 | 8.232280 | 5.517819 | 2.863094 | 3.470457 | 3.330499 |

## Local Parquet timing on 109 common answers

| Clock in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.015156 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.162728 | 0.000368 | 0.052136 | 0.002136 |
| Parquet registration | 0.000959 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.178843 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.039850 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 5.457990 | — | — | — |
| Other work inside `collect()` | 0.079866 | — | — | — |
| Public `collect()` | 5.537856 | 2.318495 | — | — |
| Arrow export | 0.237400 | 0.214507 | — | — |
| Execution through Arrow | 5.775256 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 5.815106 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 5.993949 | 2.863094 | 3.470457 | 3.330499 |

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
| Selective joins and late payloads | 11 | 1.371629 | 0.332927 | 1.038702 | 29.5% |
| Direct joins, outer joins and fanout | 22 | 1.012637 | 0.429731 | 0.582906 | 16.6% |
| Wide scans | 4 | 0.682860 | 0.204993 | 0.477867 | 13.6% |
| Grouping and DISTINCT | 30 | 1.081636 | 0.638792 | 0.442844 | 12.6% |
| Repeated inputs and subqueries | 9 | 0.632700 | 0.192092 | 0.440608 | 12.5% |
| Lookups and filters | 19 | 0.395552 | 0.158682 | 0.236870 | 6.7% |
| Decimal and conditional reductions | 2 | 0.211610 | 0.032820 | 0.178791 | 5.1% |
| Top-K | 9 | 0.359915 | 0.263112 | 0.096804 | 2.7% |
| Sets | 2 | 0.053619 | 0.036130 | 0.017488 | 0.5% |
| Windows | 1 | 0.012948 | 0.004359 | 0.008589 | 0.2% |
| **All common answers** | 109 | 5.815106 | 2.293637 | 3.521469 | 100.0% |

## ShardLoom query time by family

Each statement appears once. Engine time covers prepared query execution, including
input reads, decoding, operators, output construction, validation and certification.
A join in a TPC-H statement stays in TPC-H. The rows group whole queries.
Share uses the common cohort’s total engine time. The four time components
add to SQL through Arrow before rounding. Session setup is separate.

| Query family | Cases | Engine share | SQL declaration, s | Engine, s | Other collect, s | Arrow, s | SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| TPC-H | 21 | 35.84% | 0.004239 | 1.956115 | 0.020051 | 0.001997 | 1.982402 |
| Joins | 24 | 23.75% | 0.003639 | 1.296309 | 0.015065 | 0.001701 | 1.316714 |
| Grouping | 24 | 15.98% | 0.007933 | 0.872120 | 0.014209 | 0.046770 | 0.941031 |
| Wide scans | 4 | 11.47% | 0.005236 | 0.626028 | 0.004609 | 0.046987 | 0.682860 |
| Top-K | 9 | 6.44% | 0.001230 | 0.351413 | 0.006454 | 0.000818 | 0.359915 |
| Filters | 10 | 2.66% | 0.001572 | 0.145262 | 0.005713 | 0.000681 | 0.153227 |
| Lookups | 9 | 1.47% | 0.014822 | 0.080445 | 0.009175 | 0.137883 | 0.242325 |
| Distinct | 5 | 1.21% | 0.000710 | 0.066243 | 0.002739 | 0.000372 | 0.070064 |
| Sets | 2 | 0.95% | 0.000310 | 0.051926 | 0.001251 | 0.000132 | 0.053619 |
| Windows | 1 | 0.22% | 0.000158 | 0.012130 | 0.000599 | 0.000061 | 0.012948 |
| **All common answers** | 109 | 100.00% | 0.039850 | 5.457990 | 0.079866 | 0.237400 | 5.815106 |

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
| Standard (80) | 3.455422 | 1.686237 | 2.184582 | 1.813931 |
| TPC-H (21) | 1.982402 | 0.552114 | 0.697298 | 0.739641 |
| Constrained (8) | 0.377281 | 0.302932 | 0.346990 | 0.393777 |

## Query families on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H (21) | 1.982402 | 0.552114 | 0.697298 | 0.739641 |
| Joins (24) | 1.316714 | 0.488573 | 0.541368 | 0.469454 |
| Grouping (24) | 0.941031 | 0.628147 | 0.714763 | 0.756354 |
| Wide scans (4) | 0.682860 | 0.245560 | 0.386887 | 0.254965 |
| Top-K (9) | 0.359915 | 0.259313 | 0.410632 | 0.390498 |
| Lookups (9) | 0.242325 | 0.194148 | 0.226643 | 0.143170 |
| Filters (10) | 0.153227 | 0.065741 | 0.089436 | 0.086885 |
| Distinct (5) | 0.070064 | 0.062900 | 0.094539 | 0.057761 |
| Sets (2) | 0.053619 | 0.040427 | 0.061786 | 0.039111 |
| Windows (1) | 0.012948 | 0.004359 | 0.005518 | 0.009512 |

## Original categories on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H query workload (21) | 1.982402 | 0.552114 | 0.697298 | 0.739641 |
| Join scale & fanout (16) | 1.049258 | 0.349980 | 0.400698 | 0.338066 |
| Distribution sensitivity (33) | 1.017327 | 0.697738 | 0.805437 | 0.632589 |
| Projection & width (12) | 0.864575 | 0.436603 | 0.714045 | 0.591200 |
| Constrained memory (8) | 0.377281 | 0.302932 | 0.346990 | 0.393777 |
| Event analytics mix (11) | 0.278099 | 0.102966 | 0.135910 | 0.143847 |
| Operational BI mix (8) | 0.246163 | 0.098949 | 0.128492 | 0.108228 |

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
| SQL through Arrow | 6.169711 | 6.272399 | 0.102688 |
| Including session setup | 6.341898 | 6.451242 | 0.109344 |

**Drop** on the SQL-through-Arrow total.
