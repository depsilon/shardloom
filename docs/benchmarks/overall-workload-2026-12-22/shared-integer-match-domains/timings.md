## ShardLoom by input on the same build

File preparation is separate. Only the full Parquet workflow determines retention.

| Clock in seconds, 111 calls | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014818 | 0.014650 | 0.014725 | 0.014651 |
| Context creation | 0.157615 | 0.155903 | 0.157076 | 0.157609 |
| Registration | 0.000895 | 0.000893 | 0.000894 | 0.000894 |
| Session setup | 0.173327 | 0.171446 | 0.172695 | 0.173155 |
| SQL declaration | 0.043343 | 0.045544 | 0.043040 | 0.043477 |
| Engine execution | 4.506898 | 7.580729 | 6.375782 | 3.890062 |
| Other work inside `collect()` | 0.084217 | 0.207830 | 0.075242 | 0.069446 |
| Public `collect()` | 4.591115 | 7.788559 | 6.451024 | 3.959509 |
| Arrow export | 0.271240 | 0.269105 | 0.271324 | 0.282372 |
| Execution through Arrow | 4.862355 | 8.057664 | 6.722348 | 4.241880 |
| **SQL through Arrow** | 4.905698 | 8.103209 | 6.765388 | 4.285357 |
| **With session setup** | 5.079025 | 8.274655 | 6.938083 | 4.458512 |

### Engine execution by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.078008 | 0.501274 | 0.320689 | 0.199718 |
| Filters | 10 | 0.130533 | 0.267586 | 0.160332 | 0.081539 |
| Grouping | 25 | 0.723711 | 1.153794 | 1.029490 | 0.678878 |
| Distinct | 5 | 0.058238 | 0.088368 | 0.060965 | 0.038705 |
| Top-K | 9 | 0.317227 | 0.572248 | 0.805408 | 0.298289 |
| Joins | 24 | 0.926557 | 1.598601 | 1.119843 | 0.823684 |
| Sets | 2 | 0.050468 | 0.057143 | 0.048581 | 0.028920 |
| Windows | 1 | 0.011921 | 0.043907 | 0.013622 | 0.014453 |
| Wide scans | 4 | 0.296385 | 0.000712 | 0.449999 | 0.132993 |
| TPC-H | 22 | 1.913851 | 3.297098 | 2.366853 | 1.592884 |

### SQL through Arrow by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.234742 | 0.671855 | 0.474486 | 0.363080 |
| Filters | 10 | 0.138091 | 0.282486 | 0.167251 | 0.088156 |
| Grouping | 25 | 0.793123 | 1.242039 | 1.097301 | 0.744585 |
| Distinct | 5 | 0.061661 | 0.095514 | 0.064017 | 0.041604 |
| Top-K | 9 | 0.325290 | 0.597127 | 0.812157 | 0.304367 |
| Joins | 24 | 0.945784 | 1.634528 | 1.137426 | 0.840339 |
| Sets | 2 | 0.051986 | 0.060176 | 0.049933 | 0.030744 |
| Windows | 1 | 0.012655 | 0.045374 | 0.014296 | 0.015116 |
| Wide scans | 4 | 0.349775 | 0.066625 | 0.502846 | 0.187955 |
| TPC-H | 22 | 1.992591 | 3.407485 | 2.445676 | 1.669413 |

## Matched answers on local inputs and saved competitors (109)

| Clock in seconds | ShardLoom Parquet | ShardLoom Direct Vortex | ShardLoom ORC | ShardLoom Arrow IPC | Polars Parquet | DuckDB Parquet | DataFusion Parquet |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Imports | 0.014818 | 0.014650 | 0.014725 | 0.014651 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.157615 | 0.155903 | 0.157076 | 0.157609 | 0.000368 | 0.052136 | 0.002136 |
| Registration | 0.000895 | 0.000893 | 0.000894 | 0.000894 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.173327 | 0.171446 | 0.172695 | 0.173155 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.038479 | 0.040793 | 0.038362 | 0.038604 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 4.241083 | 7.172730 | 6.038561 | 3.639711 | — | — | — |
| Other work inside `collect()` | 0.081124 | 0.202444 | 0.072330 | 0.066601 | — | — | — |
| Public `collect()` | 4.322207 | 7.375174 | 6.110891 | 3.706312 | 2.318495 | — | — |
| Arrow export | 0.224791 | 0.223254 | 0.223726 | 0.235043 | 0.214507 | — | — |
| Execution through Arrow | 4.546998 | 7.598428 | 6.334618 | 3.941355 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 4.585477 | 7.639222 | 6.372980 | 3.979959 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 4.758804 | 7.810668 | 6.545675 | 4.153114 | 2.863094 | 3.470457 | 3.330499 |

## Local Parquet timing on 109 common answers

| Clock in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014818 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.157615 | 0.000368 | 0.052136 | 0.002136 |
| Parquet registration | 0.000895 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.173327 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.038479 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 4.241083 | — | — | — |
| Other work inside `collect()` | 0.081124 | — | — | — |
| Public `collect()` | 4.322207 | 2.318495 | — | — |
| Arrow export | 0.224791 | 0.214507 | — | — |
| Execution through Arrow | 4.546998 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 4.585477 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 4.758804 | 2.863094 | 3.470457 | 3.330499 |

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
| Selective joins and late payloads | 11 | 1.184582 | 0.332927 | 0.851655 | 37.2% |
| Repeated inputs and subqueries | 9 | 0.515778 | 0.192092 | 0.323686 | 14.1% |
| Direct joins, outer joins and fanout | 22 | 0.746484 | 0.429731 | 0.316753 | 13.8% |
| Grouping and DISTINCT | 30 | 0.868926 | 0.638792 | 0.230134 | 10.0% |
| Lookups and filters | 19 | 0.372833 | 0.158682 | 0.214151 | 9.3% |
| Wide scans | 4 | 0.349775 | 0.204993 | 0.144782 | 6.3% |
| Decimal and conditional reductions | 2 | 0.157168 | 0.032820 | 0.124348 | 5.4% |
| Top-K | 9 | 0.325290 | 0.263112 | 0.062179 | 2.7% |
| Sets | 2 | 0.051986 | 0.036130 | 0.015855 | 0.7% |
| Windows | 1 | 0.012655 | 0.004359 | 0.008295 | 0.4% |
| **All common answers** | 109 | 4.585477 | 2.293637 | 2.291840 | 100.0% |

## ShardLoom query time by family

Each statement appears once. Engine time covers prepared query execution, including
input reads, decoding, operators, output construction, validation and certification.
A join in a TPC-H statement stays in TPC-H. The rows group whole queries.
Share uses the common cohort’s total engine time. The four time components
add to SQL through Arrow before rounding. Session setup is separate.

| Query family | Cases | Engine share | SQL declaration, s | Engine, s | Other collect, s | Arrow, s | SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| TPC-H | 21 | 39.65% | 0.004018 | 1.681414 | 0.019166 | 0.001848 | 1.706446 |
| Joins | 24 | 21.85% | 0.003375 | 0.926557 | 0.014315 | 0.001536 | 0.945784 |
| Grouping | 24 | 16.28% | 0.007651 | 0.690333 | 0.014616 | 0.046447 | 0.759047 |
| Top-K | 9 | 7.48% | 0.001109 | 0.317227 | 0.006195 | 0.000760 | 0.325290 |
| Wide scans | 4 | 6.99% | 0.005302 | 0.296385 | 0.005469 | 0.042619 | 0.349775 |
| Filters | 10 | 3.08% | 0.001484 | 0.130533 | 0.005451 | 0.000623 | 0.138091 |
| Lookups | 9 | 1.84% | 0.014531 | 0.078008 | 0.011716 | 0.130488 | 0.234742 |
| Distinct | 5 | 1.37% | 0.000597 | 0.058238 | 0.002525 | 0.000301 | 0.061661 |
| Sets | 2 | 1.19% | 0.000268 | 0.050468 | 0.001138 | 0.000112 | 0.051986 |
| Windows | 1 | 0.28% | 0.000143 | 0.011921 | 0.000534 | 0.000057 | 0.012655 |
| **All common answers** | 109 | 100.00% | 0.038479 | 4.241083 | 0.081124 | 0.224791 | 4.585477 |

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
| Standard (80) | 2.562357 | 1.686237 | 2.184582 | 1.813931 |
| TPC-H (21) | 1.706446 | 0.552114 | 0.697298 | 0.739641 |
| Constrained (8) | 0.316674 | 0.302932 | 0.346990 | 0.393777 |

## Query families on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H (21) | 1.706446 | 0.552114 | 0.697298 | 0.739641 |
| Joins (24) | 0.945784 | 0.488573 | 0.541368 | 0.469454 |
| Grouping (24) | 0.759047 | 0.628147 | 0.714763 | 0.756354 |
| Wide scans (4) | 0.349775 | 0.245560 | 0.386887 | 0.254965 |
| Top-K (9) | 0.325290 | 0.259313 | 0.410632 | 0.390498 |
| Lookups (9) | 0.234742 | 0.194148 | 0.226643 | 0.143170 |
| Filters (10) | 0.138091 | 0.065741 | 0.089436 | 0.086885 |
| Distinct (5) | 0.061661 | 0.062900 | 0.094539 | 0.057761 |
| Sets (2) | 0.051986 | 0.040427 | 0.061786 | 0.039111 |
| Windows (1) | 0.012655 | 0.004359 | 0.005518 | 0.009512 |

## Original categories on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H query workload (21) | 1.706446 | 0.552114 | 0.697298 | 0.739641 |
| Distribution sensitivity (33) | 0.847957 | 0.697738 | 0.805437 | 0.632589 |
| Join scale & fanout (16) | 0.720012 | 0.349980 | 0.400698 | 0.338066 |
| Projection & width (12) | 0.517772 | 0.436603 | 0.714045 | 0.591200 |
| Constrained memory (8) | 0.316674 | 0.302932 | 0.346990 | 0.393777 |
| Event analytics mix (11) | 0.261761 | 0.102966 | 0.135910 | 0.143847 |
| Operational BI mix (8) | 0.214854 | 0.098949 | 0.128492 | 0.108228 |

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
| SQL through Arrow | 4.927960 | 4.905698 | -0.022262 |
| Including session setup | 5.102056 | 5.079025 | -0.023031 |

**Retain** on the SQL-through-Arrow total.
