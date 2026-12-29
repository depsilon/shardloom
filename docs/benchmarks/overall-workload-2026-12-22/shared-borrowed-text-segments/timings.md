## ShardLoom by input on the same build

File preparation is separate. Only the full Parquet workflow determines retention.

| Clock in seconds, 111 calls | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.015137 | 0.014846 | 0.015009 | 0.014957 |
| Context creation | 0.161749 | 0.161562 | 0.161384 | 0.162533 |
| Registration | 0.000917 | 0.000910 | 0.000925 | 0.000929 |
| Session setup | 0.177803 | 0.177318 | 0.177318 | 0.178419 |
| SQL declaration | 0.045923 | 0.047247 | 0.045400 | 0.045257 |
| Engine execution | 4.635204 | 8.094766 | 6.559923 | 4.055256 |
| Other work inside `collect()` | 0.089050 | 0.211816 | 0.079099 | 0.073774 |
| Public `collect()` | 4.724254 | 8.306581 | 6.639022 | 4.129030 |
| Arrow export | 0.283268 | 0.285056 | 0.286023 | 0.292443 |
| Execution through Arrow | 5.007522 | 8.591637 | 6.925044 | 4.421473 |
| **SQL through Arrow** | 5.053445 | 8.638884 | 6.970445 | 4.466729 |
| **With session setup** | 5.231248 | 8.816202 | 7.147763 | 4.645149 |

### Engine execution by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.079904 | 0.496317 | 0.324156 | 0.204613 |
| Filters | 10 | 0.132370 | 0.271303 | 0.162419 | 0.085253 |
| Grouping | 25 | 0.739214 | 1.177553 | 1.046869 | 0.696099 |
| Distinct | 5 | 0.059981 | 0.092282 | 0.062817 | 0.040225 |
| Top-K | 9 | 0.317632 | 0.600165 | 0.827513 | 0.311477 |
| Joins | 24 | 0.944162 | 2.187089 | 1.133558 | 0.841264 |
| Sets | 2 | 0.052470 | 0.058009 | 0.049796 | 0.030111 |
| Windows | 1 | 0.012008 | 0.043830 | 0.013813 | 0.014551 |
| Wide scans | 4 | 0.313375 | 0.000757 | 0.465437 | 0.136524 |
| TPC-H | 22 | 1.984089 | 3.167460 | 2.473545 | 1.695140 |

### SQL through Arrow by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.241206 | 0.673835 | 0.485526 | 0.368826 |
| Filters | 10 | 0.140462 | 0.286550 | 0.169503 | 0.092261 |
| Grouping | 25 | 0.815170 | 1.268886 | 1.119527 | 0.767259 |
| Distinct | 5 | 0.063847 | 0.099797 | 0.066160 | 0.043382 |
| Top-K | 9 | 0.326237 | 0.626061 | 0.834560 | 0.317993 |
| Joins | 24 | 0.965018 | 2.224358 | 1.152233 | 0.859428 |
| Sets | 2 | 0.054143 | 0.061116 | 0.051354 | 0.032093 |
| Windows | 1 | 0.012890 | 0.045357 | 0.014509 | 0.015254 |
| Wide scans | 4 | 0.367576 | 0.068865 | 0.520173 | 0.193816 |
| TPC-H | 22 | 2.066895 | 3.284059 | 2.556900 | 1.776417 |

## Matched answers on local inputs and saved competitors (109)

| Clock in seconds | ShardLoom Parquet | ShardLoom Direct Vortex | ShardLoom ORC | ShardLoom Arrow IPC | Polars Parquet | DuckDB Parquet | DataFusion Parquet |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Imports | 0.015137 | 0.014846 | 0.015009 | 0.014957 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.161749 | 0.161562 | 0.161384 | 0.162533 | 0.000368 | 0.052136 | 0.002136 |
| Registration | 0.000917 | 0.000910 | 0.000925 | 0.000929 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.177803 | 0.177318 | 0.177318 | 0.178419 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.040892 | 0.042266 | 0.040532 | 0.040248 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 4.316555 | 7.628754 | 6.168420 | 3.750365 | — | — | — |
| Other work inside `collect()` | 0.085779 | 0.205986 | 0.076050 | 0.070809 | — | — | — |
| Public `collect()` | 4.402334 | 7.834740 | 6.244470 | 3.821174 | 2.318495 | — | — |
| Arrow export | 0.234190 | 0.232591 | 0.235442 | 0.241975 | 0.214507 | — | — |
| Execution through Arrow | 4.636524 | 8.067331 | 6.479912 | 4.063149 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 4.677416 | 8.109597 | 6.520444 | 4.103398 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 4.855219 | 8.286915 | 6.697762 | 4.281817 | 2.863094 | 3.470457 | 3.330499 |

## Local Parquet timing on 109 common answers

| Clock in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.015137 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.161749 | 0.000368 | 0.052136 | 0.002136 |
| Parquet registration | 0.000917 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.177803 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.040892 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 4.316555 | — | — | — |
| Other work inside `collect()` | 0.085779 | — | — | — |
| Public `collect()` | 4.402334 | 2.318495 | — | — |
| Arrow export | 0.234190 | 0.214507 | — | — |
| Execution through Arrow | 4.636524 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 4.677416 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 4.855219 | 2.863094 | 3.470457 | 3.330499 |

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
| Selective joins and late payloads | 11 | 1.183280 | 0.332927 | 0.850353 | 35.7% |
| Repeated inputs and subqueries | 9 | 0.532334 | 0.192092 | 0.340242 | 14.3% |
| Direct joins, outer joins and fanout | 22 | 0.764469 | 0.429731 | 0.334738 | 14.0% |
| Grouping and DISTINCT | 30 | 0.894130 | 0.638792 | 0.255338 | 10.7% |
| Lookups and filters | 19 | 0.381668 | 0.158682 | 0.222986 | 9.4% |
| Wide scans | 4 | 0.367576 | 0.204993 | 0.162583 | 6.8% |
| Decimal and conditional reductions | 2 | 0.160690 | 0.032820 | 0.127870 | 5.4% |
| Top-K | 9 | 0.326237 | 0.263112 | 0.063126 | 2.6% |
| Sets | 2 | 0.054143 | 0.036130 | 0.018012 | 0.8% |
| Windows | 1 | 0.012890 | 0.004359 | 0.008531 | 0.4% |
| **All common answers** | 109 | 4.677416 | 2.293637 | 2.383779 | 100.0% |

## ShardLoom query time by family

Each statement appears once. Engine time covers prepared query execution, including
input reads, decoding, operators, output construction, validation and certification.
A join in a TPC-H statement stays in TPC-H. The rows group whole queries.
Share uses the common cohort’s total engine time. The four time components
add to SQL through Arrow before rounding. Session setup is separate.

| Query family | Cases | Engine share | SQL declaration, s | Engine, s | Other collect, s | Arrow, s | SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| TPC-H | 21 | 39.38% | 0.004199 | 1.699859 | 0.020136 | 0.001932 | 1.726126 |
| Joins | 24 | 21.87% | 0.003741 | 0.944162 | 0.015409 | 0.001706 | 0.965018 |
| Grouping | 24 | 16.33% | 0.008087 | 0.704794 | 0.015472 | 0.051557 | 0.779910 |
| Top-K | 9 | 7.36% | 0.001276 | 0.317632 | 0.006542 | 0.000787 | 0.326237 |
| Wide scans | 4 | 7.26% | 0.005254 | 0.313375 | 0.005687 | 0.043261 | 0.367576 |
| Filters | 10 | 3.07% | 0.001576 | 0.132370 | 0.005825 | 0.000691 | 0.140462 |
| Lookups | 9 | 1.85% | 0.015565 | 0.079904 | 0.012013 | 0.133724 | 0.241206 |
| Distinct | 5 | 1.39% | 0.000716 | 0.059981 | 0.002815 | 0.000335 | 0.063847 |
| Sets | 2 | 1.22% | 0.000309 | 0.052470 | 0.001232 | 0.000132 | 0.054143 |
| Windows | 1 | 0.28% | 0.000170 | 0.012008 | 0.000648 | 0.000064 | 0.012890 |
| **All common answers** | 109 | 100.00% | 0.040892 | 4.316555 | 0.085779 | 0.234190 | 4.677416 |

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
| Standard (80) | 2.621291 | 1.686237 | 2.184582 | 1.813931 |
| TPC-H (21) | 1.726126 | 0.552114 | 0.697298 | 0.739641 |
| Constrained (8) | 0.329999 | 0.302932 | 0.346990 | 0.393777 |

## Query families on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H (21) | 1.726126 | 0.552114 | 0.697298 | 0.739641 |
| Joins (24) | 0.965018 | 0.488573 | 0.541368 | 0.469454 |
| Grouping (24) | 0.779910 | 0.628147 | 0.714763 | 0.756354 |
| Wide scans (4) | 0.367576 | 0.245560 | 0.386887 | 0.254965 |
| Top-K (9) | 0.326237 | 0.259313 | 0.410632 | 0.390498 |
| Lookups (9) | 0.241206 | 0.194148 | 0.226643 | 0.143170 |
| Filters (10) | 0.140462 | 0.065741 | 0.089436 | 0.086885 |
| Distinct (5) | 0.063847 | 0.062900 | 0.094539 | 0.057761 |
| Sets (2) | 0.054143 | 0.040427 | 0.061786 | 0.039111 |
| Windows (1) | 0.012890 | 0.004359 | 0.005518 | 0.009512 |

## Original categories on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H query workload (21) | 1.726126 | 0.552114 | 0.697298 | 0.739641 |
| Distribution sensitivity (33) | 0.861307 | 0.697738 | 0.805437 | 0.632589 |
| Join scale & fanout (16) | 0.733446 | 0.349980 | 0.400698 | 0.338066 |
| Projection & width (12) | 0.537345 | 0.436603 | 0.714045 | 0.591200 |
| Constrained memory (8) | 0.329999 | 0.302932 | 0.346990 | 0.393777 |
| Event analytics mix (11) | 0.267114 | 0.102966 | 0.135910 | 0.143847 |
| Operational BI mix (8) | 0.222080 | 0.098949 | 0.128492 | 0.108228 |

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
| SQL through Arrow | 4.914316 | 5.053445 | 0.139129 |
| Including session setup | 5.084745 | 5.231248 | 0.146503 |

**Drop** on the SQL-through-Arrow total.
