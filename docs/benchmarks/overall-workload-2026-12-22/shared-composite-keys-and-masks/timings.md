## ShardLoom by input on the same build

File preparation is separate. Only the full Parquet workflow determines retention.

| Clock in seconds, 111 calls | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.015047 | 0.014749 | 0.014707 | 0.014870 |
| Context creation | 0.159761 | 0.160512 | 0.160006 | 0.159432 |
| Registration | 0.000956 | 0.000909 | 0.000960 | 0.000906 |
| Session setup | 0.175764 | 0.176170 | 0.175673 | 0.175208 |
| SQL declaration | 0.045744 | 0.047277 | 0.045757 | 0.045766 |
| Engine execution | 4.603417 | 7.963993 | 6.484981 | 3.980972 |
| Other work inside `collect()` | 0.088632 | 0.211401 | 0.078966 | 0.073263 |
| Public `collect()` | 4.692049 | 8.175394 | 6.563947 | 4.054235 |
| Arrow export | 0.283108 | 0.281116 | 0.285598 | 0.287708 |
| Execution through Arrow | 4.975157 | 8.456510 | 6.849545 | 4.341943 |
| **SQL through Arrow** | 5.020901 | 8.503787 | 6.895302 | 4.387709 |
| **With session setup** | 5.196665 | 8.679957 | 7.070974 | 4.562917 |

### Engine execution by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.079744 | 0.486201 | 0.323093 | 0.206591 |
| Filters | 10 | 0.131150 | 0.271522 | 0.163237 | 0.084203 |
| Grouping | 25 | 0.679187 | 1.081979 | 0.972049 | 0.624981 |
| Distinct | 5 | 0.060820 | 0.094466 | 0.062527 | 0.039569 |
| Top-K | 9 | 0.321480 | 0.595181 | 0.826943 | 0.312363 |
| Joins | 24 | 0.947900 | 2.156616 | 1.145398 | 0.843435 |
| Sets | 2 | 0.051425 | 0.058546 | 0.048918 | 0.029910 |
| Windows | 1 | 0.012264 | 0.043599 | 0.013817 | 0.014560 |
| Wide scans | 4 | 0.305429 | 0.000741 | 0.464674 | 0.132149 |
| TPC-H | 22 | 2.014017 | 3.175142 | 2.464324 | 1.693209 |

### SQL through Arrow by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.241670 | 0.664055 | 0.483279 | 0.370686 |
| Filters | 10 | 0.139058 | 0.286981 | 0.170447 | 0.091178 |
| Grouping | 25 | 0.751185 | 1.171128 | 1.045315 | 0.697675 |
| Distinct | 5 | 0.064591 | 0.102286 | 0.065757 | 0.042763 |
| Top-K | 9 | 0.330010 | 0.620981 | 0.834273 | 0.318780 |
| Joins | 24 | 0.968537 | 2.194019 | 1.164347 | 0.861498 |
| Sets | 2 | 0.053083 | 0.061632 | 0.050403 | 0.031931 |
| Windows | 1 | 0.013029 | 0.045136 | 0.014504 | 0.015284 |
| Wide scans | 4 | 0.363003 | 0.069274 | 0.519013 | 0.185162 |
| TPC-H | 22 | 2.096733 | 3.288295 | 2.547963 | 1.772752 |

## Matched answers on local inputs and saved competitors (109)

| Clock in seconds | ShardLoom Parquet | ShardLoom Direct Vortex | ShardLoom ORC | ShardLoom Arrow IPC | Polars Parquet | DuckDB Parquet | DataFusion Parquet |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Imports | 0.015047 | 0.014749 | 0.014707 | 0.014870 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.159761 | 0.160512 | 0.160006 | 0.159432 | 0.000368 | 0.052136 | 0.002136 |
| Registration | 0.000956 | 0.000909 | 0.000960 | 0.000906 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.175764 | 0.176170 | 0.175673 | 0.175208 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.040814 | 0.042240 | 0.040715 | 0.040622 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 4.288587 | 7.493940 | 6.092073 | 3.679461 | — | — | — |
| Other work inside `collect()` | 0.085422 | 0.205847 | 0.075998 | 0.070399 | — | — | — |
| Public `collect()` | 4.374009 | 7.699787 | 6.168071 | 3.749859 | 2.318495 | — | — |
| Arrow export | 0.233975 | 0.231127 | 0.234293 | 0.238679 | 0.214507 | — | — |
| Execution through Arrow | 4.607984 | 7.930914 | 6.402364 | 3.988538 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 4.648798 | 7.973154 | 6.443079 | 4.029161 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 4.824562 | 8.149325 | 6.618752 | 4.204369 | 2.863094 | 3.470457 | 3.330499 |

## Local Parquet timing on 109 common answers

| Clock in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.015047 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.159761 | 0.000368 | 0.052136 | 0.002136 |
| Parquet registration | 0.000956 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.175764 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.040814 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 4.288587 | — | — | — |
| Other work inside `collect()` | 0.085422 | — | — | — |
| Public `collect()` | 4.374009 | 2.318495 | — | — |
| Arrow export | 0.233975 | 0.214507 | — | — |
| Execution through Arrow | 4.607984 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 4.648798 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 4.824562 | 2.863094 | 3.470457 | 3.330499 |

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
| Selective joins and late payloads | 11 | 1.223533 | 0.332927 | 0.890606 | 37.8% |
| Direct joins, outer joins and fanout | 22 | 0.766543 | 0.429731 | 0.336812 | 14.3% |
| Repeated inputs and subqueries | 9 | 0.528614 | 0.192092 | 0.336522 | 14.3% |
| Lookups and filters | 19 | 0.380728 | 0.158682 | 0.222046 | 9.4% |
| Grouping and DISTINCT | 30 | 0.829025 | 0.638792 | 0.190233 | 8.1% |
| Wide scans | 4 | 0.363003 | 0.204993 | 0.158010 | 6.7% |
| Decimal and conditional reductions | 2 | 0.161229 | 0.032820 | 0.128409 | 5.5% |
| Top-K | 9 | 0.330010 | 0.263112 | 0.066899 | 2.8% |
| Sets | 2 | 0.053083 | 0.036130 | 0.016952 | 0.7% |
| Windows | 1 | 0.013029 | 0.004359 | 0.008670 | 0.4% |
| **All common answers** | 109 | 4.648798 | 2.293637 | 2.355160 | 100.0% |

## ShardLoom query time by family

Each statement appears once. Engine time covers prepared query execution, including
input reads, decoding, operators, output construction, validation and certification.
A join in a TPC-H statement stays in TPC-H. The rows group whole queries.
Share uses the common cohort’s total engine time. The four time components
add to SQL through Arrow before rounding. Session setup is separate.

| Query family | Cases | Engine share | SQL declaration, s | Engine, s | Other collect, s | Arrow, s | SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| TPC-H | 21 | 40.42% | 0.004124 | 1.733303 | 0.020171 | 0.001927 | 1.759525 |
| Joins | 24 | 22.10% | 0.003687 | 0.947900 | 0.015250 | 0.001700 | 0.968537 |
| Grouping | 24 | 15.04% | 0.008356 | 0.645071 | 0.015449 | 0.047414 | 0.716290 |
| Top-K | 9 | 7.50% | 0.001248 | 0.321480 | 0.006484 | 0.000799 | 0.330010 |
| Wide scans | 4 | 7.12% | 0.005191 | 0.305429 | 0.005643 | 0.046740 | 0.363003 |
| Filters | 10 | 3.06% | 0.001587 | 0.131150 | 0.005684 | 0.000638 | 0.139058 |
| Lookups | 9 | 1.86% | 0.015481 | 0.079744 | 0.012226 | 0.134218 | 0.241670 |
| Distinct | 5 | 1.42% | 0.000677 | 0.060820 | 0.002743 | 0.000351 | 0.064591 |
| Sets | 2 | 1.20% | 0.000310 | 0.051425 | 0.001221 | 0.000127 | 0.053083 |
| Windows | 1 | 0.29% | 0.000152 | 0.012264 | 0.000553 | 0.000061 | 0.013029 |
| **All common answers** | 109 | 100.00% | 0.040814 | 4.288587 | 0.085422 | 0.233975 | 4.648798 |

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
| Standard (80) | 2.575307 | 1.686237 | 2.184582 | 1.813931 |
| TPC-H (21) | 1.759525 | 0.552114 | 0.697298 | 0.739641 |
| Constrained (8) | 0.313966 | 0.302932 | 0.346990 | 0.393777 |

## Query families on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H (21) | 1.759525 | 0.552114 | 0.697298 | 0.739641 |
| Joins (24) | 0.968537 | 0.488573 | 0.541368 | 0.469454 |
| Grouping (24) | 0.716290 | 0.628147 | 0.714763 | 0.756354 |
| Wide scans (4) | 0.363003 | 0.245560 | 0.386887 | 0.254965 |
| Top-K (9) | 0.330010 | 0.259313 | 0.410632 | 0.390498 |
| Lookups (9) | 0.241670 | 0.194148 | 0.226643 | 0.143170 |
| Filters (10) | 0.139058 | 0.065741 | 0.089436 | 0.086885 |
| Distinct (5) | 0.064591 | 0.062900 | 0.094539 | 0.057761 |
| Sets (2) | 0.053083 | 0.040427 | 0.061786 | 0.039111 |
| Windows (1) | 0.013029 | 0.004359 | 0.005518 | 0.009512 |

## Original categories on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H query workload (21) | 1.759525 | 0.552114 | 0.697298 | 0.739641 |
| Distribution sensitivity (33) | 0.834152 | 0.697738 | 0.805437 | 0.632589 |
| Join scale & fanout (16) | 0.736882 | 0.349980 | 0.400698 | 0.338066 |
| Projection & width (12) | 0.533369 | 0.436603 | 0.714045 | 0.591200 |
| Constrained memory (8) | 0.313966 | 0.302932 | 0.346990 | 0.393777 |
| Event analytics mix (11) | 0.250651 | 0.102966 | 0.135910 | 0.143847 |
| Operational BI mix (8) | 0.220253 | 0.098949 | 0.128492 | 0.108228 |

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
| SQL through Arrow | 4.902397 | 5.020901 | 0.118503 |
| Including session setup | 5.072651 | 5.196665 | 0.124013 |

**Drop** on the SQL-through-Arrow total.
