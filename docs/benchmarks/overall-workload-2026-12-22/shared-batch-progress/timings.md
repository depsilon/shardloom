## ShardLoom by input on the same build

File preparation is separate. Only the full Parquet workflow determines retention.

| Clock in seconds, 111 calls | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014581 | 0.014634 | 0.014609 | 0.014553 |
| Context creation | 0.156338 | 0.156076 | 0.157779 | 0.157277 |
| Registration | 0.000894 | 0.000887 | 0.000895 | 0.000902 |
| Session setup | 0.171813 | 0.171597 | 0.173284 | 0.172732 |
| SQL declaration | 0.042294 | 0.043736 | 0.042868 | 0.042294 |
| Engine execution | 5.697568 | 10.354524 | 8.244416 | 5.444259 |
| Other work inside `collect()` | 0.077521 | 0.192461 | 0.068692 | 0.063264 |
| Public `collect()` | 5.775090 | 10.546984 | 8.313108 | 5.507523 |
| Arrow export | 0.275765 | 0.273459 | 0.275064 | 0.287029 |
| Execution through Arrow | 6.050855 | 10.820443 | 8.588172 | 5.794552 |
| **SQL through Arrow** | 6.093148 | 10.864180 | 8.631040 | 5.836847 |
| **With session setup** | 6.264962 | 11.035777 | 8.804323 | 6.009578 |

### Engine execution by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.078501 | 0.441172 | 0.318855 | 0.211583 |
| Filters | 10 | 0.138728 | 0.245579 | 0.170829 | 0.085471 |
| Grouping | 25 | 0.879039 | 1.622929 | 1.423498 | 0.914097 |
| Distinct | 5 | 0.113264 | 0.121621 | 0.135036 | 0.096176 |
| Top-K | 9 | 0.338410 | 1.100635 | 1.052347 | 0.551752 |
| Joins | 24 | 1.247666 | 3.187028 | 1.532850 | 1.179393 |
| Sets | 2 | 0.049393 | 0.073572 | 0.051300 | 0.029754 |
| Windows | 1 | 0.011829 | 0.067250 | 0.013647 | 0.013941 |
| Wide scans | 4 | 0.601100 | 0.000705 | 0.773675 | 0.432142 |
| TPC-H | 22 | 2.239638 | 3.494032 | 2.772380 | 1.929949 |

### SQL through Arrow by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.231890 | 0.609425 | 0.469231 | 0.373440 |
| Filters | 10 | 0.146132 | 0.260313 | 0.177535 | 0.092065 |
| Grouping | 25 | 0.945578 | 1.705110 | 1.489105 | 0.981791 |
| Distinct | 5 | 0.116747 | 0.128687 | 0.138176 | 0.099148 |
| Top-K | 9 | 0.346458 | 1.124225 | 1.059097 | 0.557834 |
| Joins | 24 | 1.266547 | 3.222565 | 1.550173 | 1.195944 |
| Sets | 2 | 0.050876 | 0.076421 | 0.052639 | 0.031607 |
| Windows | 1 | 0.012542 | 0.068624 | 0.014284 | 0.014581 |
| Wide scans | 4 | 0.657395 | 0.067091 | 0.828424 | 0.485592 |
| TPC-H | 22 | 2.318984 | 3.601719 | 2.852375 | 2.004843 |

## Matched answers on local inputs and saved competitors (109)

| Clock in seconds | ShardLoom Parquet | ShardLoom Direct Vortex | ShardLoom ORC | ShardLoom Arrow IPC | Polars Parquet | DuckDB Parquet | DataFusion Parquet |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Imports | 0.014581 | 0.014634 | 0.014609 | 0.014553 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.156338 | 0.156076 | 0.157779 | 0.157277 | 0.000368 | 0.052136 | 0.002136 |
| Registration | 0.000894 | 0.000887 | 0.000895 | 0.000902 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.171813 | 0.171597 | 0.173284 | 0.172732 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.037624 | 0.039021 | 0.038121 | 0.037659 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 5.320506 | 9.854757 | 7.778902 | 5.066598 | — | — | — |
| Other work inside `collect()` | 0.075483 | 0.188219 | 0.066742 | 0.061480 | — | — | — |
| Public `collect()` | 5.395989 | 10.042976 | 7.845644 | 5.128078 | 2.318495 | — | — |
| Arrow export | 0.227243 | 0.225512 | 0.225035 | 0.240018 | 0.214507 | — | — |
| Execution through Arrow | 5.623232 | 10.268488 | 8.070679 | 5.368096 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 5.660855 | 10.307510 | 8.108799 | 5.405754 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 5.832669 | 10.479107 | 8.282083 | 5.578486 | 2.863094 | 3.470457 | 3.330499 |

## Local Parquet timing on 109 common answers

| Clock in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014581 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.156338 | 0.000368 | 0.052136 | 0.002136 |
| Parquet registration | 0.000894 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.171813 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.037624 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 5.320506 | — | — | — |
| Other work inside `collect()` | 0.075483 | — | — | — |
| Public `collect()` | 5.395989 | 2.318495 | — | — |
| Arrow export | 0.227243 | 0.214507 | — | — |
| Execution through Arrow | 5.623232 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 5.660855 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 5.832669 | 2.863094 | 3.470457 | 3.330499 |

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
| Selective joins and late payloads | 11 | 1.329561 | 0.332927 | 0.996634 | 29.6% |
| Direct joins, outer joins and fanout | 22 | 0.972265 | 0.429731 | 0.542534 | 16.1% |
| Grouping and DISTINCT | 30 | 1.101519 | 0.638792 | 0.462727 | 13.7% |
| Wide scans | 4 | 0.657395 | 0.204993 | 0.452402 | 13.4% |
| Repeated inputs and subqueries | 9 | 0.609027 | 0.192092 | 0.416935 | 12.4% |
| Lookups and filters | 19 | 0.378022 | 0.158682 | 0.219340 | 6.5% |
| Decimal and conditional reductions | 2 | 0.203191 | 0.032820 | 0.170372 | 5.1% |
| Top-K | 9 | 0.346458 | 0.263112 | 0.083346 | 2.5% |
| Sets | 2 | 0.050876 | 0.036130 | 0.014746 | 0.4% |
| Windows | 1 | 0.012542 | 0.004359 | 0.008183 | 0.2% |
| **All common answers** | 109 | 5.660855 | 2.293637 | 3.367218 | 100.0% |

## ShardLoom query time by family

Each statement appears once. Engine time covers prepared query execution, including
input reads, decoding, operators, output construction, validation and certification.
A join in a TPC-H statement stays in TPC-H. The rows group whole queries.
Share uses the common cohort’s total engine time. The four time components
add to SQL through Arrow before rounding. Session setup is separate.

| Query family | Cases | Engine share | SQL declaration, s | Engine, s | Other collect, s | Arrow, s | SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| TPC-H | 21 | 35.63% | 0.003966 | 1.895506 | 0.019119 | 0.001750 | 1.920340 |
| Joins | 24 | 23.45% | 0.003276 | 1.247666 | 0.014117 | 0.001488 | 1.266547 |
| Grouping | 24 | 15.90% | 0.007833 | 0.846109 | 0.013433 | 0.044553 | 0.911928 |
| Wide scans | 4 | 11.30% | 0.004977 | 0.601100 | 0.004436 | 0.046882 | 0.657395 |
| Top-K | 9 | 6.36% | 0.001097 | 0.338410 | 0.006195 | 0.000755 | 0.346458 |
| Filters | 10 | 2.61% | 0.001430 | 0.138728 | 0.005372 | 0.000603 | 0.146132 |
| Distinct | 5 | 2.13% | 0.000611 | 0.113264 | 0.002566 | 0.000305 | 0.116747 |
| Lookups | 9 | 1.48% | 0.014030 | 0.078501 | 0.008614 | 0.130745 | 0.231890 |
| Sets | 2 | 0.93% | 0.000262 | 0.049393 | 0.001106 | 0.000114 | 0.050876 |
| Windows | 1 | 0.22% | 0.000140 | 0.011829 | 0.000524 | 0.000049 | 0.012542 |
| **All common answers** | 109 | 100.00% | 0.037624 | 5.320506 | 0.075483 | 0.227243 | 5.660855 |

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
| Standard (80) | 3.362355 | 1.686237 | 2.184582 | 1.813931 |
| TPC-H (21) | 1.920340 | 0.552114 | 0.697298 | 0.739641 |
| Constrained (8) | 0.378160 | 0.302932 | 0.346990 | 0.393777 |

## Query families on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H (21) | 1.920340 | 0.552114 | 0.697298 | 0.739641 |
| Joins (24) | 1.266547 | 0.488573 | 0.541368 | 0.469454 |
| Grouping (24) | 0.911928 | 0.628147 | 0.714763 | 0.756354 |
| Wide scans (4) | 0.657395 | 0.245560 | 0.386887 | 0.254965 |
| Top-K (9) | 0.346458 | 0.259313 | 0.410632 | 0.390498 |
| Lookups (9) | 0.231890 | 0.194148 | 0.226643 | 0.143170 |
| Filters (10) | 0.146132 | 0.065741 | 0.089436 | 0.086885 |
| Distinct (5) | 0.116747 | 0.062900 | 0.094539 | 0.057761 |
| Sets (2) | 0.050876 | 0.040427 | 0.061786 | 0.039111 |
| Windows (1) | 0.012542 | 0.004359 | 0.005518 | 0.009512 |

## Original categories on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H query workload (21) | 1.920340 | 0.552114 | 0.697298 | 0.739641 |
| Join scale & fanout (16) | 1.015648 | 0.349980 | 0.400698 | 0.338066 |
| Distribution sensitivity (33) | 0.993610 | 0.697738 | 0.805437 | 0.632589 |
| Projection & width (12) | 0.831506 | 0.436603 | 0.714045 | 0.591200 |
| Constrained memory (8) | 0.378160 | 0.302932 | 0.346990 | 0.393777 |
| Event analytics mix (11) | 0.280755 | 0.102966 | 0.135910 | 0.143847 |
| Operational BI mix (8) | 0.240836 | 0.098949 | 0.128492 | 0.108228 |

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
| SQL through Arrow | 6.367579 | 6.093148 | -0.274430 |
| Including session setup | 6.541897 | 6.264962 | -0.276936 |

**Retain** on the SQL-through-Arrow total.
