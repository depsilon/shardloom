## ShardLoom by input on the same build

File preparation is separate. Only the full Parquet workflow determines retention.

| Clock in seconds, 111 calls | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014614 | 0.014586 | 0.014785 | 0.014698 |
| Context creation | 0.157194 | 0.156534 | 0.156554 | 0.157377 |
| Registration | 0.000900 | 0.000898 | 0.000902 | 0.000897 |
| Session setup | 0.172708 | 0.172019 | 0.172241 | 0.172971 |
| SQL declaration | 0.044003 | 0.045075 | 0.043114 | 0.042680 |
| Engine execution | 4.675467 | 8.031924 | 6.574027 | 4.134083 |
| Other work inside `collect()` | 0.085212 | 0.205489 | 0.074416 | 0.068859 |
| Public `collect()` | 4.760680 | 8.237413 | 6.648442 | 4.202942 |
| Arrow export | 0.282171 | 0.280214 | 0.273358 | 0.278698 |
| Execution through Arrow | 5.042851 | 8.517627 | 6.921800 | 4.481640 |
| **SQL through Arrow** | 5.086854 | 8.562702 | 6.964914 | 4.524320 |
| **With session setup** | 5.259561 | 8.734720 | 7.137155 | 4.697291 |

### Engine execution by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.077992 | 0.482852 | 0.320703 | 0.216903 |
| Filters | 10 | 0.130362 | 0.268011 | 0.159959 | 0.084331 |
| Grouping | 25 | 0.728021 | 1.162426 | 1.035120 | 0.689096 |
| Distinct | 5 | 0.059702 | 0.088375 | 0.062144 | 0.039525 |
| Top-K | 9 | 0.296159 | 0.573680 | 0.783527 | 0.294931 |
| Joins | 24 | 0.928376 | 2.075851 | 1.122997 | 0.830335 |
| Sets | 2 | 0.050525 | 0.056617 | 0.048556 | 0.029407 |
| Windows | 1 | 0.011671 | 0.043676 | 0.013366 | 0.014351 |
| Wide scans | 4 | 0.299928 | 0.000710 | 0.452172 | 0.143629 |
| TPC-H | 22 | 2.092731 | 3.279725 | 2.575483 | 1.791576 |

### SQL through Arrow by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.238721 | 0.657722 | 0.476457 | 0.374612 |
| Filters | 10 | 0.138142 | 0.283013 | 0.166726 | 0.090936 |
| Grouping | 25 | 0.802521 | 1.250897 | 1.102579 | 0.759030 |
| Distinct | 5 | 0.063267 | 0.095547 | 0.065137 | 0.042479 |
| Top-K | 9 | 0.304300 | 0.598847 | 0.790371 | 0.300818 |
| Joins | 24 | 0.948133 | 2.111826 | 1.140487 | 0.846922 |
| Sets | 2 | 0.052077 | 0.059578 | 0.049930 | 0.031297 |
| Windows | 1 | 0.012406 | 0.045147 | 0.014025 | 0.014977 |
| Wide scans | 4 | 0.353316 | 0.069894 | 0.504176 | 0.195023 |
| TPC-H | 22 | 2.173972 | 3.390230 | 2.655026 | 1.868225 |

## Matched answers on local inputs and saved competitors (109)

| Clock in seconds | ShardLoom Parquet | ShardLoom Direct Vortex | ShardLoom ORC | ShardLoom Arrow IPC | Polars Parquet | DuckDB Parquet | DataFusion Parquet |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Imports | 0.014614 | 0.014586 | 0.014785 | 0.014698 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.157194 | 0.156534 | 0.156554 | 0.157377 | 0.000368 | 0.052136 | 0.002136 |
| Registration | 0.000900 | 0.000898 | 0.000902 | 0.000897 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.172708 | 0.172019 | 0.172241 | 0.172971 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.039178 | 0.040113 | 0.038359 | 0.037953 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 4.290878 | 7.508107 | 6.114219 | 3.769087 | — | — | — |
| Other work inside `collect()` | 0.082144 | 0.200079 | 0.071511 | 0.066086 | — | — | — |
| Public `collect()` | 4.373022 | 7.708186 | 6.185730 | 3.835173 | 2.318495 | — | — |
| Arrow export | 0.233122 | 0.231630 | 0.224908 | 0.230978 | 0.214507 | — | — |
| Execution through Arrow | 4.606144 | 7.939816 | 6.410639 | 4.066151 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 4.645322 | 7.979929 | 6.448998 | 4.104103 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 4.818029 | 8.151947 | 6.621239 | 4.277074 | 2.863094 | 3.470457 | 3.330499 |

## Local Parquet timing on 109 common answers

| Clock in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014614 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.157194 | 0.000368 | 0.052136 | 0.002136 |
| Parquet registration | 0.000900 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.172708 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.039178 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 4.290878 | — | — | — |
| Other work inside `collect()` | 0.082144 | — | — | — |
| Public `collect()` | 4.373022 | 2.318495 | — | — |
| Arrow export | 0.233122 | 0.214507 | — | — |
| Execution through Arrow | 4.606144 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 4.645322 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 4.818029 | 2.863094 | 3.470457 | 3.330499 |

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
| Selective joins and late payloads | 11 | 1.189885 | 0.332927 | 0.856959 | 36.4% |
| Repeated inputs and subqueries | 9 | 0.521742 | 0.192092 | 0.329650 | 14.0% |
| Direct joins, outer joins and fanout | 22 | 0.751884 | 0.429731 | 0.322153 | 13.7% |
| Grouping and DISTINCT | 30 | 0.878227 | 0.638792 | 0.239435 | 10.2% |
| Lookups and filters | 19 | 0.376862 | 0.158682 | 0.218180 | 9.3% |
| Decimal and conditional reductions | 2 | 0.204622 | 0.032820 | 0.171802 | 7.3% |
| Wide scans | 4 | 0.353316 | 0.204993 | 0.148323 | 6.3% |
| Top-K | 9 | 0.304300 | 0.263112 | 0.041188 | 1.8% |
| Sets | 2 | 0.052077 | 0.036130 | 0.015946 | 0.7% |
| Windows | 1 | 0.012406 | 0.004359 | 0.008047 | 0.3% |
| **All common answers** | 109 | 4.645322 | 2.293637 | 2.351685 | 100.0% |

## ShardLoom query time by family

Each statement appears once. Engine time covers prepared query execution, including
input reads, decoding, operators, output construction, validation and certification.
A join in a TPC-H statement stays in TPC-H. The rows group whole queries.
Share uses the common cohort’s total engine time. The four time components
add to SQL through Arrow before rounding. Session setup is separate.

| Query family | Cases | Engine share | SQL declaration, s | Engine, s | Other collect, s | Arrow, s | SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| TPC-H | 21 | 40.61% | 0.004056 | 1.742656 | 0.019187 | 0.001823 | 1.767721 |
| Joins | 24 | 21.64% | 0.003445 | 0.928376 | 0.014717 | 0.001594 | 0.948133 |
| Grouping | 24 | 16.16% | 0.008020 | 0.693507 | 0.014846 | 0.050866 | 0.767239 |
| Wide scans | 4 | 6.99% | 0.005056 | 0.299928 | 0.005462 | 0.042870 | 0.353316 |
| Top-K | 9 | 6.90% | 0.001130 | 0.296159 | 0.006258 | 0.000753 | 0.304300 |
| Filters | 10 | 3.04% | 0.001519 | 0.130362 | 0.005626 | 0.000635 | 0.138142 |
| Lookups | 9 | 1.82% | 0.014903 | 0.077992 | 0.011747 | 0.134078 | 0.238721 |
| Distinct | 5 | 1.39% | 0.000631 | 0.059702 | 0.002621 | 0.000313 | 0.063267 |
| Sets | 2 | 1.18% | 0.000276 | 0.050525 | 0.001148 | 0.000127 | 0.052077 |
| Windows | 1 | 0.27% | 0.000142 | 0.011671 | 0.000532 | 0.000061 | 0.012406 |
| **All common answers** | 109 | 100.00% | 0.039178 | 4.290878 | 0.082144 | 0.233122 | 4.645322 |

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
| Standard (80) | 2.554152 | 1.686237 | 2.184582 | 1.813931 |
| TPC-H (21) | 1.767721 | 0.552114 | 0.697298 | 0.739641 |
| Constrained (8) | 0.323448 | 0.302932 | 0.346990 | 0.393777 |

## Query families on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H (21) | 1.767721 | 0.552114 | 0.697298 | 0.739641 |
| Joins (24) | 0.948133 | 0.488573 | 0.541368 | 0.469454 |
| Grouping (24) | 0.767239 | 0.628147 | 0.714763 | 0.756354 |
| Wide scans (4) | 0.353316 | 0.245560 | 0.386887 | 0.254965 |
| Top-K (9) | 0.304300 | 0.259313 | 0.410632 | 0.390498 |
| Lookups (9) | 0.238721 | 0.194148 | 0.226643 | 0.143170 |
| Filters (10) | 0.138142 | 0.065741 | 0.089436 | 0.086885 |
| Distinct (5) | 0.063267 | 0.062900 | 0.094539 | 0.057761 |
| Sets (2) | 0.052077 | 0.040427 | 0.061786 | 0.039111 |
| Windows (1) | 0.012406 | 0.004359 | 0.005518 | 0.009512 |

## Original categories on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H query workload (21) | 1.767721 | 0.552114 | 0.697298 | 0.739641 |
| Distribution sensitivity (33) | 0.852324 | 0.697738 | 0.805437 | 0.632589 |
| Join scale & fanout (16) | 0.720309 | 0.349980 | 0.400698 | 0.338066 |
| Projection & width (12) | 0.504885 | 0.436603 | 0.714045 | 0.591200 |
| Constrained memory (8) | 0.323448 | 0.302932 | 0.346990 | 0.393777 |
| Event analytics mix (11) | 0.262760 | 0.102966 | 0.135910 | 0.143847 |
| Operational BI mix (8) | 0.213875 | 0.098949 | 0.128492 | 0.108228 |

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
| SQL through Arrow | 5.071260 | 5.086854 | 0.015593 |
| Including session setup | 5.241894 | 5.259561 | 0.017667 |

**Drop** on the SQL-through-Arrow total.
