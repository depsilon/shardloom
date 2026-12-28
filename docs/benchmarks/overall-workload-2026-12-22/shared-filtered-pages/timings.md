## ShardLoom by input on the same build

File preparation is separate. Only the full Parquet workflow determines retention.

| Clock in seconds, 111 calls | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014617 | 0.014508 | 0.014646 | 0.014710 |
| Context creation | 0.156121 | 0.156340 | 0.156154 | 0.158666 |
| Registration | 0.000894 | 0.000897 | 0.000893 | 0.000941 |
| Session setup | 0.171632 | 0.171745 | 0.171693 | 0.174317 |
| SQL declaration | 0.042953 | 0.044691 | 0.042987 | 0.043087 |
| Engine execution | 5.398317 | 9.591262 | 7.622595 | 5.016236 |
| Other work inside `collect()` | 0.083652 | 0.202971 | 0.074367 | 0.069037 |
| Public `collect()` | 5.481969 | 9.794233 | 7.696961 | 5.085274 |
| Arrow export | 0.277111 | 0.273698 | 0.276405 | 0.281490 |
| Execution through Arrow | 5.759080 | 10.067932 | 7.973366 | 5.366764 |
| **SQL through Arrow** | 5.802033 | 10.112623 | 8.016354 | 5.409851 |
| **With session setup** | 5.973665 | 10.284368 | 8.188047 | 5.584169 |

### Engine execution by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.076514 | 0.483314 | 0.320765 | 0.209757 |
| Filters | 10 | 0.139553 | 0.355782 | 0.170718 | 0.091592 |
| Grouping | 25 | 0.755942 | 1.458129 | 1.158298 | 0.771097 |
| Distinct | 5 | 0.057154 | 0.122110 | 0.060821 | 0.037403 |
| Top-K | 9 | 0.326774 | 1.050547 | 0.968976 | 0.456759 |
| Joins | 24 | 1.260307 | 2.437810 | 1.521233 | 1.189320 |
| Sets | 2 | 0.050399 | 0.078144 | 0.048844 | 0.028952 |
| Windows | 1 | 0.012040 | 0.067967 | 0.013587 | 0.014385 |
| Wide scans | 4 | 0.513755 | 0.000745 | 0.691710 | 0.335046 |
| TPC-H | 22 | 2.205879 | 3.536715 | 2.667643 | 1.881925 |

### SQL through Arrow by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.233961 | 0.655962 | 0.473370 | 0.369899 |
| Filters | 10 | 0.146896 | 0.370700 | 0.177451 | 0.098059 |
| Grouping | 25 | 0.825922 | 1.545097 | 1.226135 | 0.836736 |
| Distinct | 5 | 0.060668 | 0.129441 | 0.063853 | 0.040339 |
| Top-K | 9 | 0.334722 | 1.074667 | 0.975642 | 0.462747 |
| Joins | 24 | 1.279364 | 2.473720 | 1.538480 | 1.205759 |
| Sets | 2 | 0.051949 | 0.081116 | 0.050180 | 0.030806 |
| Windows | 1 | 0.012769 | 0.069445 | 0.014231 | 0.015018 |
| Wide scans | 4 | 0.569754 | 0.066290 | 0.750201 | 0.390471 |
| TPC-H | 22 | 2.286029 | 3.646185 | 2.746810 | 1.960017 |

## Matched answers on local inputs and saved competitors (109)

| Clock in seconds | ShardLoom Parquet | ShardLoom Direct Vortex | ShardLoom ORC | ShardLoom Arrow IPC | Polars Parquet | DuckDB Parquet | DataFusion Parquet |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Imports | 0.014617 | 0.014508 | 0.014646 | 0.014710 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.156121 | 0.156340 | 0.156154 | 0.158666 | 0.000368 | 0.052136 | 0.002136 |
| Registration | 0.000894 | 0.000897 | 0.000893 | 0.000941 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.171632 | 0.171745 | 0.171693 | 0.174317 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.038120 | 0.039796 | 0.038239 | 0.037980 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 5.017819 | 9.059457 | 7.157642 | 4.646802 | — | — | — |
| Other work inside `collect()` | 0.080592 | 0.197556 | 0.071464 | 0.066101 | — | — | — |
| Public `collect()` | 5.098411 | 9.257013 | 7.229106 | 4.712903 | 2.318495 | — | — |
| Arrow export | 0.228999 | 0.225971 | 0.228386 | 0.232854 | 0.214507 | — | — |
| Execution through Arrow | 5.327410 | 9.482984 | 7.457492 | 4.945758 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 5.365530 | 9.522780 | 7.495731 | 4.983738 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 5.537162 | 9.694525 | 7.667424 | 5.158055 | 2.863094 | 3.470457 | 3.330499 |

## Local Parquet timing on 109 common answers

| Clock in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014617 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.156121 | 0.000368 | 0.052136 | 0.002136 |
| Parquet registration | 0.000894 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.171632 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.038120 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 5.017819 | — | — | — |
| Other work inside `collect()` | 0.080592 | — | — | — |
| Public `collect()` | 5.098411 | 2.318495 | — | — |
| Arrow export | 0.228999 | 0.214507 | — | — |
| Execution through Arrow | 5.327410 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 5.365530 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 5.537162 | 2.863094 | 3.470457 | 3.330499 |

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
| Selective joins and late payloads | 11 | 1.343962 | 0.332927 | 1.011036 | 32.9% |
| Direct joins, outer joins and fanout | 22 | 0.973636 | 0.429731 | 0.543905 | 17.7% |
| Repeated inputs and subqueries | 9 | 0.572231 | 0.192092 | 0.380139 | 12.4% |
| Wide scans | 4 | 0.569754 | 0.204993 | 0.364761 | 11.9% |
| Grouping and DISTINCT | 30 | 0.920068 | 0.638792 | 0.281276 | 9.2% |
| Lookups and filters | 19 | 0.380856 | 0.158682 | 0.222174 | 7.2% |
| Decimal and conditional reductions | 2 | 0.205582 | 0.032820 | 0.172762 | 5.6% |
| Top-K | 9 | 0.334722 | 0.263112 | 0.071610 | 2.3% |
| Sets | 2 | 0.051949 | 0.036130 | 0.015818 | 0.5% |
| Windows | 1 | 0.012769 | 0.004359 | 0.008410 | 0.3% |
| **All common answers** | 109 | 5.365530 | 2.293637 | 3.071893 | 100.0% |

## ShardLoom query time by family

Each statement appears once. Engine time covers prepared query execution, including
input reads, decoding, operators, output construction, validation and certification.
A join in a TPC-H statement stays in TPC-H. The rows group whole queries.
Share uses the common cohort’s total engine time. The four time components
add to SQL through Arrow before rounding. Session setup is separate.

| Query family | Cases | Engine share | SQL declaration, s | Engine, s | Other collect, s | Arrow, s | SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| TPC-H | 21 | 37.05% | 0.004004 | 1.859078 | 0.019042 | 0.001820 | 1.883944 |
| Joins | 24 | 25.12% | 0.003343 | 1.260307 | 0.014208 | 0.001506 | 1.279364 |
| Grouping | 24 | 14.39% | 0.007713 | 0.722245 | 0.014566 | 0.046980 | 0.791505 |
| Wide scans | 4 | 10.24% | 0.005083 | 0.513755 | 0.005498 | 0.045419 | 0.569754 |
| Top-K | 9 | 6.51% | 0.001105 | 0.326774 | 0.006095 | 0.000748 | 0.334722 |
| Filters | 10 | 2.78% | 0.001429 | 0.139553 | 0.005328 | 0.000586 | 0.146896 |
| Lookups | 9 | 1.52% | 0.014366 | 0.076514 | 0.011604 | 0.131477 | 0.233961 |
| Distinct | 5 | 1.14% | 0.000651 | 0.057154 | 0.002571 | 0.000291 | 0.060668 |
| Sets | 2 | 1.00% | 0.000288 | 0.050399 | 0.001147 | 0.000115 | 0.051949 |
| Windows | 1 | 0.24% | 0.000139 | 0.012040 | 0.000533 | 0.000056 | 0.012769 |
| **All common answers** | 109 | 100.00% | 0.038120 | 5.017819 | 0.080592 | 0.228999 | 5.365530 |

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
| Standard (80) | 3.141923 | 1.686237 | 2.184582 | 1.813931 |
| TPC-H (21) | 1.883944 | 0.552114 | 0.697298 | 0.739641 |
| Constrained (8) | 0.339663 | 0.302932 | 0.346990 | 0.393777 |

## Query families on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H (21) | 1.883944 | 0.552114 | 0.697298 | 0.739641 |
| Joins (24) | 1.279364 | 0.488573 | 0.541368 | 0.469454 |
| Grouping (24) | 0.791505 | 0.628147 | 0.714763 | 0.756354 |
| Wide scans (4) | 0.569754 | 0.245560 | 0.386887 | 0.254965 |
| Top-K (9) | 0.334722 | 0.259313 | 0.410632 | 0.390498 |
| Lookups (9) | 0.233961 | 0.194148 | 0.226643 | 0.143170 |
| Filters (10) | 0.146896 | 0.065741 | 0.089436 | 0.086885 |
| Distinct (5) | 0.060668 | 0.062900 | 0.094539 | 0.057761 |
| Sets (2) | 0.051949 | 0.040427 | 0.061786 | 0.039111 |
| Windows (1) | 0.012769 | 0.004359 | 0.005518 | 0.009512 |

## Original categories on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H query workload (21) | 1.883944 | 0.552114 | 0.697298 | 0.739641 |
| Join scale & fanout (16) | 1.029128 | 0.349980 | 0.400698 | 0.338066 |
| Distribution sensitivity (33) | 0.887346 | 0.697738 | 0.805437 | 0.632589 |
| Projection & width (12) | 0.744901 | 0.436603 | 0.714045 | 0.591200 |
| Constrained memory (8) | 0.339663 | 0.302932 | 0.346990 | 0.393777 |
| Event analytics mix (11) | 0.264045 | 0.102966 | 0.135910 | 0.143847 |
| Operational BI mix (8) | 0.216504 | 0.098949 | 0.128492 | 0.108228 |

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
| SQL through Arrow | 5.817975 | 5.802033 | -0.015942 |
| Including session setup | 5.991937 | 5.973665 | -0.018273 |

**Retain** on the SQL-through-Arrow total.
