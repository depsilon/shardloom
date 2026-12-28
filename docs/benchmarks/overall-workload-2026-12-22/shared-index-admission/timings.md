## ShardLoom by input on the same build

File preparation is separate. Only the full Parquet workflow determines retention.

| Clock in seconds, 111 calls | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014706 | 0.014445 | 0.014690 | 0.014703 |
| Context creation | 0.159255 | 0.156015 | 0.156438 | 0.159068 |
| Registration | 0.000908 | 0.000891 | 0.000904 | 0.000906 |
| Session setup | 0.174869 | 0.171351 | 0.172032 | 0.174677 |
| SQL declaration | 0.042628 | 0.044537 | 0.042531 | 0.042608 |
| Engine execution | 5.424747 | 10.128922 | 7.752907 | 5.038015 |
| Other work inside `collect()` | 0.078473 | 0.193142 | 0.068674 | 0.062942 |
| Public `collect()` | 5.503220 | 10.322064 | 7.821581 | 5.100957 |
| Arrow export | 0.281718 | 0.275586 | 0.273642 | 0.279749 |
| Execution through Arrow | 5.784938 | 10.597649 | 8.095223 | 5.380707 |
| **SQL through Arrow** | 5.827566 | 10.642187 | 8.137754 | 5.423314 |
| **With session setup** | 6.002435 | 10.813537 | 8.309785 | 5.597991 |

### Engine execution by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.079300 | 0.445250 | 0.323254 | 0.206542 |
| Filters | 10 | 0.139875 | 0.240944 | 0.171122 | 0.086421 |
| Grouping | 25 | 0.749219 | 1.415385 | 1.153483 | 0.761369 |
| Distinct | 5 | 0.055826 | 0.118817 | 0.060937 | 0.037018 |
| Top-K | 9 | 0.328468 | 1.054035 | 1.055663 | 0.536758 |
| Joins | 24 | 1.276567 | 3.237146 | 1.523177 | 1.168400 |
| Sets | 2 | 0.050260 | 0.072844 | 0.050338 | 0.030079 |
| Windows | 1 | 0.012695 | 0.070566 | 0.014076 | 0.014980 |
| Wide scans | 4 | 0.514720 | 0.000741 | 0.699187 | 0.340336 |
| TPC-H | 22 | 2.217817 | 3.473195 | 2.701670 | 1.856112 |

### SQL through Arrow by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.234733 | 0.610832 | 0.472177 | 0.360798 |
| Filters | 10 | 0.147455 | 0.255818 | 0.177809 | 0.092948 |
| Grouping | 25 | 0.818448 | 1.500975 | 1.219106 | 0.827447 |
| Distinct | 5 | 0.059268 | 0.125744 | 0.063962 | 0.039930 |
| Top-K | 9 | 0.336475 | 1.077366 | 1.062497 | 0.542740 |
| Joins | 24 | 1.295877 | 3.273156 | 1.540283 | 1.184809 |
| Sets | 2 | 0.051816 | 0.075699 | 0.051674 | 0.031896 |
| Windows | 1 | 0.013460 | 0.071949 | 0.014727 | 0.015645 |
| Wide scans | 4 | 0.571414 | 0.064570 | 0.753337 | 0.394957 |
| TPC-H | 22 | 2.298621 | 3.586078 | 2.782182 | 1.932146 |

## Matched answers on local inputs and saved competitors (109)

| Clock in seconds | ShardLoom Parquet | ShardLoom Direct Vortex | ShardLoom ORC | ShardLoom Arrow IPC | Polars Parquet | DuckDB Parquet | DataFusion Parquet |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Imports | 0.014706 | 0.014445 | 0.014690 | 0.014703 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.159255 | 0.156015 | 0.156438 | 0.159068 | 0.000368 | 0.052136 | 0.002136 |
| Registration | 0.000908 | 0.000891 | 0.000904 | 0.000906 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.174869 | 0.171351 | 0.172032 | 0.174677 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.037584 | 0.039872 | 0.037782 | 0.037591 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 5.038863 | 9.609124 | 7.279518 | 4.668728 | — | — | — |
| Other work inside `collect()` | 0.076318 | 0.188865 | 0.066757 | 0.061125 | — | — | — |
| Public `collect()` | 5.115180 | 9.797989 | 7.346275 | 4.729853 | 2.318495 | — | — |
| Arrow export | 0.232374 | 0.223589 | 0.223478 | 0.231965 | 0.214507 | — | — |
| Execution through Arrow | 5.347554 | 10.021578 | 7.569753 | 4.961818 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 5.385138 | 10.061449 | 7.607534 | 4.999409 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 5.560007 | 10.232800 | 7.779566 | 5.174086 | 2.863094 | 3.470457 | 3.330499 |

## Local Parquet timing on 109 common answers

| Clock in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014706 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.159255 | 0.000368 | 0.052136 | 0.002136 |
| Parquet registration | 0.000908 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.174869 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.037584 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 5.038863 | — | — | — |
| Other work inside `collect()` | 0.076318 | — | — | — |
| Public `collect()` | 5.115180 | 2.318495 | — | — |
| Arrow export | 0.232374 | 0.214507 | — | — |
| Execution through Arrow | 5.347554 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 5.385138 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 5.560007 | 2.863094 | 3.470457 | 3.330499 |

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
| Selective joins and late payloads | 11 | 1.340144 | 0.332927 | 1.007217 | 32.6% |
| Direct joins, outer joins and fanout | 22 | 0.985096 | 0.429731 | 0.555365 | 18.0% |
| Repeated inputs and subqueries | 9 | 0.581712 | 0.192092 | 0.389620 | 12.6% |
| Wide scans | 4 | 0.571414 | 0.204993 | 0.366421 | 11.9% |
| Grouping and DISTINCT | 30 | 0.913690 | 0.638792 | 0.274898 | 8.9% |
| Lookups and filters | 19 | 0.382188 | 0.158682 | 0.223505 | 7.2% |
| Decimal and conditional reductions | 2 | 0.209144 | 0.032820 | 0.176325 | 5.7% |
| Top-K | 9 | 0.336475 | 0.263112 | 0.073363 | 2.4% |
| Sets | 2 | 0.051816 | 0.036130 | 0.015686 | 0.5% |
| Windows | 1 | 0.013460 | 0.004359 | 0.009101 | 0.3% |
| **All common answers** | 109 | 5.385138 | 2.293637 | 3.091501 | 100.0% |

## ShardLoom query time by family

Each statement appears once. Engine time covers prepared query execution, including
input reads, decoding, operators, output construction, validation and certification.
A join in a TPC-H statement stays in TPC-H. The rows group whole queries.
Share uses the common cohort’s total engine time. The four time components
add to SQL through Arrow before rounding. Session setup is separate.

| Query family | Cases | Engine share | SQL declaration, s | Engine, s | Other collect, s | Arrow, s | SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| TPC-H | 21 | 37.01% | 0.004015 | 1.864907 | 0.019179 | 0.001820 | 1.889921 |
| Joins | 24 | 25.33% | 0.003319 | 1.276567 | 0.014442 | 0.001548 | 1.295877 |
| Grouping | 24 | 14.21% | 0.007585 | 0.716244 | 0.013531 | 0.047361 | 0.784720 |
| Wide scans | 4 | 10.22% | 0.004851 | 0.514720 | 0.004461 | 0.047382 | 0.571414 |
| Top-K | 9 | 6.52% | 0.001119 | 0.328468 | 0.006132 | 0.000756 | 0.336475 |
| Filters | 10 | 2.78% | 0.001487 | 0.139875 | 0.005468 | 0.000624 | 0.147455 |
| Lookups | 9 | 1.57% | 0.014184 | 0.079300 | 0.008854 | 0.132395 | 0.234733 |
| Distinct | 5 | 1.11% | 0.000589 | 0.055826 | 0.002540 | 0.000313 | 0.059268 |
| Sets | 2 | 1.00% | 0.000284 | 0.050260 | 0.001156 | 0.000116 | 0.051816 |
| Windows | 1 | 0.25% | 0.000152 | 0.012695 | 0.000555 | 0.000058 | 0.013460 |
| **All common answers** | 109 | 100.00% | 0.037584 | 5.038863 | 0.076318 | 0.232374 | 5.385138 |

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
| Standard (80) | 3.153455 | 1.686237 | 2.184582 | 1.813931 |
| TPC-H (21) | 1.889921 | 0.552114 | 0.697298 | 0.739641 |
| Constrained (8) | 0.341762 | 0.302932 | 0.346990 | 0.393777 |

## Query families on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H (21) | 1.889921 | 0.552114 | 0.697298 | 0.739641 |
| Joins (24) | 1.295877 | 0.488573 | 0.541368 | 0.469454 |
| Grouping (24) | 0.784720 | 0.628147 | 0.714763 | 0.756354 |
| Wide scans (4) | 0.571414 | 0.245560 | 0.386887 | 0.254965 |
| Top-K (9) | 0.336475 | 0.259313 | 0.410632 | 0.390498 |
| Lookups (9) | 0.234733 | 0.194148 | 0.226643 | 0.143170 |
| Filters (10) | 0.147455 | 0.065741 | 0.089436 | 0.086885 |
| Distinct (5) | 0.059268 | 0.062900 | 0.094539 | 0.057761 |
| Sets (2) | 0.051816 | 0.040427 | 0.061786 | 0.039111 |
| Windows (1) | 0.013460 | 0.004359 | 0.005518 | 0.009512 |

## Original categories on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H query workload (21) | 1.889921 | 0.552114 | 0.697298 | 0.739641 |
| Join scale & fanout (16) | 1.039965 | 0.349980 | 0.400698 | 0.338066 |
| Distribution sensitivity (33) | 0.891990 | 0.697738 | 0.805437 | 0.632589 |
| Projection & width (12) | 0.746708 | 0.436603 | 0.714045 | 0.591200 |
| Constrained memory (8) | 0.341762 | 0.302932 | 0.346990 | 0.393777 |
| Event analytics mix (11) | 0.255155 | 0.102966 | 0.135910 | 0.143847 |
| Operational BI mix (8) | 0.219637 | 0.098949 | 0.128492 | 0.108228 |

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
| SQL through Arrow | 5.814554 | 5.827566 | 0.013012 |
| Including session setup | 5.989284 | 6.002435 | 0.013151 |

**Drop** on the SQL-through-Arrow total.
