## ShardLoom by input on the same build

File preparation is separate. Only the full Parquet workflow determines retention.

| Clock in seconds, 111 calls | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014647 | 0.014707 | 0.014658 | 0.014834 |
| Context creation | 0.156647 | 0.157288 | 0.156185 | 0.156674 |
| Registration | 0.000893 | 0.000895 | 0.000883 | 0.000904 |
| Session setup | 0.172187 | 0.172889 | 0.171727 | 0.172413 |
| SQL declaration | 0.043034 | 0.044068 | 0.042464 | 0.042254 |
| Engine execution | 5.772081 | 10.393887 | 8.194198 | 5.429957 |
| Other work inside `collect()` | 0.078234 | 0.194200 | 0.069247 | 0.064013 |
| Public `collect()` | 5.850315 | 10.588087 | 8.263445 | 5.493970 |
| Arrow export | 0.276361 | 0.275720 | 0.272214 | 0.278694 |
| Execution through Arrow | 6.126677 | 10.863807 | 8.535658 | 5.772664 |
| **SQL through Arrow** | 6.169711 | 10.907875 | 8.578122 | 5.814918 |
| **With session setup** | 6.341898 | 11.080764 | 8.749849 | 5.987330 |

### Engine execution by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.077942 | 0.444124 | 0.316510 | 0.203682 |
| Filters | 10 | 0.140107 | 0.240335 | 0.170953 | 0.085897 |
| Grouping | 25 | 0.889841 | 1.652067 | 1.321113 | 0.903594 |
| Distinct | 5 | 0.114030 | 0.123782 | 0.124557 | 0.096556 |
| Top-K | 9 | 0.340855 | 1.088134 | 1.050059 | 0.547264 |
| Joins | 24 | 1.259480 | 3.230202 | 1.509119 | 1.173738 |
| Sets | 2 | 0.049868 | 0.076947 | 0.049909 | 0.030182 |
| Windows | 1 | 0.011926 | 0.067357 | 0.013721 | 0.013885 |
| Wide scans | 4 | 0.593670 | 0.000736 | 0.771946 | 0.432300 |
| TPC-H | 22 | 2.294362 | 3.470202 | 2.866311 | 1.942860 |

### SQL through Arrow by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.233557 | 0.613641 | 0.468819 | 0.357652 |
| Filters | 10 | 0.147702 | 0.255425 | 0.177597 | 0.092551 |
| Grouping | 25 | 0.957211 | 1.737442 | 1.386012 | 0.969914 |
| Distinct | 5 | 0.117574 | 0.130961 | 0.127682 | 0.099609 |
| Top-K | 9 | 0.348918 | 1.111877 | 1.056965 | 0.553295 |
| Joins | 24 | 1.278670 | 3.266276 | 1.526487 | 1.190544 |
| Sets | 2 | 0.051425 | 0.079823 | 0.051341 | 0.032078 |
| Windows | 1 | 0.012636 | 0.068779 | 0.014366 | 0.014560 |
| Wide scans | 4 | 0.648869 | 0.064847 | 0.825891 | 0.485292 |
| TPC-H | 22 | 2.373148 | 3.578804 | 2.942962 | 2.019423 |

## Matched answers on local inputs and saved competitors (109)

| Clock in seconds | ShardLoom Parquet | ShardLoom Direct Vortex | ShardLoom ORC | ShardLoom Arrow IPC | Polars Parquet | DuckDB Parquet | DataFusion Parquet |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Imports | 0.014647 | 0.014707 | 0.014658 | 0.014834 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.156647 | 0.157288 | 0.156185 | 0.156674 | 0.000368 | 0.052136 | 0.002136 |
| Registration | 0.000893 | 0.000895 | 0.000883 | 0.000904 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.172187 | 0.172889 | 0.171727 | 0.172413 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.038127 | 0.039372 | 0.037736 | 0.037631 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 5.385512 | 9.891192 | 7.702245 | 5.047410 | — | — | — |
| Other work inside `collect()` | 0.076156 | 0.189975 | 0.067311 | 0.062206 | — | — | — |
| Public `collect()` | 5.461668 | 10.081168 | 7.769556 | 5.109616 | 2.318495 | — | — |
| Arrow export | 0.228905 | 0.227227 | 0.225924 | 0.230392 | 0.214507 | — | — |
| Execution through Arrow | 5.690573 | 10.308394 | 7.995480 | 5.340008 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 5.728701 | 10.347766 | 8.033216 | 5.377639 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 5.900888 | 10.520655 | 8.204942 | 5.550051 | 2.863094 | 3.470457 | 3.330499 |

## Local Parquet timing on 109 common answers

| Clock in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014647 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.156647 | 0.000368 | 0.052136 | 0.002136 |
| Parquet registration | 0.000893 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.172187 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.038127 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 5.385512 | — | — | — |
| Other work inside `collect()` | 0.076156 | — | — | — |
| Public `collect()` | 5.461668 | 2.318495 | — | — |
| Arrow export | 0.228905 | 0.214507 | — | — |
| Execution through Arrow | 5.690573 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 5.728701 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 5.900888 | 2.863094 | 3.470457 | 3.330499 |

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
| Selective joins and late payloads | 11 | 1.355006 | 0.332927 | 1.022080 | 29.8% |
| Direct joins, outer joins and fanout | 22 | 0.982375 | 0.429731 | 0.552644 | 16.1% |
| Grouping and DISTINCT | 30 | 1.111220 | 0.638792 | 0.472429 | 13.8% |
| Wide scans | 4 | 0.648869 | 0.204993 | 0.443876 | 12.9% |
| Repeated inputs and subqueries | 9 | 0.626494 | 0.192092 | 0.434402 | 12.6% |
| Lookups and filters | 19 | 0.381260 | 0.158682 | 0.222578 | 6.5% |
| Decimal and conditional reductions | 2 | 0.210497 | 0.032820 | 0.177678 | 5.2% |
| Top-K | 9 | 0.348918 | 0.263112 | 0.085807 | 2.5% |
| Sets | 2 | 0.051425 | 0.036130 | 0.015295 | 0.4% |
| Windows | 1 | 0.012636 | 0.004359 | 0.008277 | 0.2% |
| **All common answers** | 109 | 5.728701 | 2.293637 | 3.435064 | 100.0% |

## ShardLoom query time by family

Each statement appears once. Engine time covers prepared query execution, including
input reads, decoding, operators, output construction, validation and certification.
A join in a TPC-H statement stays in TPC-H. The rows group whole queries.
Share uses the common cohort’s total engine time. The four time components
add to SQL through Arrow before rounding. Session setup is separate.

| Query family | Cases | Engine share | SQL declaration, s | Engine, s | Other collect, s | Arrow, s | SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| TPC-H | 21 | 36.07% | 0.003984 | 1.942662 | 0.019251 | 0.001826 | 1.967723 |
| Joins | 24 | 23.39% | 0.003345 | 1.259480 | 0.014263 | 0.001581 | 1.278670 |
| Grouping | 24 | 15.88% | 0.007655 | 0.854971 | 0.013615 | 0.045385 | 0.921625 |
| Wide scans | 4 | 11.02% | 0.005034 | 0.593670 | 0.004497 | 0.045667 | 0.648869 |
| Top-K | 9 | 6.33% | 0.001128 | 0.340855 | 0.006170 | 0.000765 | 0.348918 |
| Filters | 10 | 2.60% | 0.001509 | 0.140107 | 0.005456 | 0.000630 | 0.147702 |
| Distinct | 5 | 2.12% | 0.000632 | 0.114030 | 0.002579 | 0.000333 | 0.117574 |
| Lookups | 9 | 1.45% | 0.014416 | 0.077942 | 0.008675 | 0.132523 | 0.233557 |
| Sets | 2 | 0.93% | 0.000286 | 0.049868 | 0.001130 | 0.000141 | 0.051425 |
| Windows | 1 | 0.22% | 0.000138 | 0.011926 | 0.000519 | 0.000054 | 0.012636 |
| **All common answers** | 109 | 100.00% | 0.038127 | 5.385512 | 0.076156 | 0.228905 | 5.728701 |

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
| Standard (80) | 3.380560 | 1.686237 | 2.184582 | 1.813931 |
| TPC-H (21) | 1.967723 | 0.552114 | 0.697298 | 0.739641 |
| Constrained (8) | 0.380417 | 0.302932 | 0.346990 | 0.393777 |

## Query families on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H (21) | 1.967723 | 0.552114 | 0.697298 | 0.739641 |
| Joins (24) | 1.278670 | 0.488573 | 0.541368 | 0.469454 |
| Grouping (24) | 0.921625 | 0.628147 | 0.714763 | 0.756354 |
| Wide scans (4) | 0.648869 | 0.245560 | 0.386887 | 0.254965 |
| Top-K (9) | 0.348918 | 0.259313 | 0.410632 | 0.390498 |
| Lookups (9) | 0.233557 | 0.194148 | 0.226643 | 0.143170 |
| Filters (10) | 0.147702 | 0.065741 | 0.089436 | 0.086885 |
| Distinct (5) | 0.117574 | 0.062900 | 0.094539 | 0.057761 |
| Sets (2) | 0.051425 | 0.040427 | 0.061786 | 0.039111 |
| Windows (1) | 0.012636 | 0.004359 | 0.005518 | 0.009512 |

## Original categories on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H query workload (21) | 1.967723 | 0.552114 | 0.697298 | 0.739641 |
| Join scale & fanout (16) | 1.024485 | 0.349980 | 0.400698 | 0.338066 |
| Distribution sensitivity (33) | 1.006091 | 0.697738 | 0.805437 | 0.632589 |
| Projection & width (12) | 0.822992 | 0.436603 | 0.714045 | 0.591200 |
| Constrained memory (8) | 0.380417 | 0.302932 | 0.346990 | 0.393777 |
| Event analytics mix (11) | 0.287281 | 0.102966 | 0.135910 | 0.143847 |
| Operational BI mix (8) | 0.239711 | 0.098949 | 0.128492 | 0.108228 |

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
| SQL through Arrow | 6.184155 | 6.169711 | -0.014444 |
| Including session setup | 6.358805 | 6.341898 | -0.016907 |

**Retain** on the SQL-through-Arrow total.
