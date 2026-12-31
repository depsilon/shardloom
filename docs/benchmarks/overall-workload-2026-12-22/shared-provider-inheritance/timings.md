## ShardLoom by input on the same build

File preparation is separate. Only the full Parquet workflow determines retention.

| Clock in seconds, 111 calls | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.017273 | 0.017556 | 0.017511 | 0.017530 |
| Context creation | 0.183441 | 0.184085 | 0.184797 | 0.185305 |
| Registration | 0.000895 | 0.000899 | 0.000904 | 0.000904 |
| Session setup | 0.201609 | 0.202540 | 0.203213 | 0.203739 |
| SQL declaration | 0.047144 | 0.048796 | 0.047542 | 0.047043 |
| Engine execution | 4.050079 | 7.346934 | 5.211194 | 4.193663 |
| Other work inside `collect()` | 0.149738 | 0.263745 | 0.135597 | 0.150804 |
| Public `collect()` | 4.199817 | 7.610679 | 5.346791 | 4.344467 |
| Arrow export | 0.344818 | 0.341978 | 0.346086 | 0.345968 |
| Execution through Arrow | 4.544634 | 7.952657 | 5.692877 | 4.690436 |
| **SQL through Arrow** | 4.591778 | 8.001454 | 5.740419 | 4.737479 |
| **With session setup** | 4.793387 | 8.203994 | 5.943631 | 4.941218 |

### Engine execution by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.091692 | 0.563891 | 0.303882 | 0.345200 |
| Filters | 10 | 0.131871 | 0.298320 | 0.145195 | 0.081660 |
| Grouping | 25 | 0.745842 | 1.233982 | 0.986173 | 0.734047 |
| Distinct | 5 | 0.058063 | 0.088832 | 0.056811 | 0.038672 |
| Top-K | 9 | 0.324460 | 0.614486 | 0.761089 | 0.323249 |
| Joins | 24 | 0.794221 | 1.585655 | 0.912048 | 0.761897 |
| Sets | 2 | 0.048926 | 0.057096 | 0.043854 | 0.028474 |
| Windows | 1 | 0.011959 | 0.043716 | 0.013291 | 0.014399 |
| Wide scans | 4 | 0.243762 | 0.000742 | 0.000417 | 0.292903 |
| TPC-H | 22 | 1.599283 | 2.860213 | 1.988432 | 1.573162 |

### SQL through Arrow by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.286068 | 0.777331 | 0.497690 | 0.540104 |
| Filters | 10 | 0.139693 | 0.313823 | 0.152364 | 0.088313 |
| Grouping | 25 | 0.828607 | 1.333739 | 1.067645 | 0.814484 |
| Distinct | 5 | 0.061643 | 0.096009 | 0.059946 | 0.041658 |
| Top-K | 9 | 0.332569 | 0.640188 | 0.767965 | 0.329407 |
| Joins | 24 | 0.844488 | 1.647892 | 0.950728 | 0.820707 |
| Sets | 2 | 0.050485 | 0.060051 | 0.045384 | 0.030322 |
| Windows | 1 | 0.012739 | 0.045164 | 0.013971 | 0.015072 |
| Wide scans | 4 | 0.311770 | 0.081099 | 0.065840 | 0.358024 |
| TPC-H | 22 | 1.723716 | 3.006158 | 2.118885 | 1.699388 |

## Matched answers on local inputs and saved competitors (109)

| Clock in seconds | ShardLoom Parquet | ShardLoom Direct Vortex | ShardLoom ORC | ShardLoom Arrow IPC | Polars Parquet | DuckDB Parquet | DataFusion Parquet |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Imports | 0.017273 | 0.017556 | 0.017511 | 0.017530 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.183441 | 0.184085 | 0.184797 | 0.185305 | 0.000368 | 0.052136 | 0.002136 |
| Registration | 0.000895 | 0.000899 | 0.000904 | 0.000904 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.201609 | 0.202540 | 0.203213 | 0.203739 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.041786 | 0.043421 | 0.042099 | 0.041672 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 3.841443 | 7.000573 | 4.934276 | 3.968752 | — | — | — |
| Other work inside `collect()` | 0.146264 | 0.257325 | 0.132308 | 0.147705 | — | — | — |
| Public `collect()` | 3.987707 | 7.257898 | 5.066584 | 4.116457 | 2.318495 | — | — |
| Arrow export | 0.285723 | 0.285655 | 0.284934 | 0.287403 | 0.214507 | — | — |
| Execution through Arrow | 4.273430 | 7.543553 | 5.351517 | 4.403860 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 4.315216 | 7.586974 | 5.393616 | 4.445532 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 4.516825 | 7.789515 | 5.596829 | 4.649271 | 2.863094 | 3.470457 | 3.330499 |

## Local Parquet timing on 109 common answers

| Clock in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.017273 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.183441 | 0.000368 | 0.052136 | 0.002136 |
| Parquet registration | 0.000895 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.201609 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.041786 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 3.841443 | — | — | — |
| Other work inside `collect()` | 0.146264 | — | — | — |
| Public `collect()` | 3.987707 | 2.318495 | — | — |
| Arrow export | 0.285723 | 0.214507 | — | — |
| Execution through Arrow | 4.273430 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 4.315216 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 4.516825 | 2.863094 | 3.470457 | 3.330499 |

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
| Selective joins and late payloads | 11 | 0.862280 | 0.332927 | 0.529354 | 26.2% |
| Direct joins, outer joins and fanout | 22 | 0.770657 | 0.429731 | 0.340926 | 16.9% |
| Repeated inputs and subqueries | 9 | 0.505294 | 0.192092 | 0.313202 | 15.5% |
| Grouping and DISTINCT | 30 | 0.906385 | 0.638792 | 0.267593 | 13.2% |
| Lookups and filters | 19 | 0.425761 | 0.158682 | 0.267079 | 13.2% |
| Wide scans | 4 | 0.311770 | 0.204993 | 0.106777 | 5.3% |
| Decimal and conditional reductions | 2 | 0.137276 | 0.032820 | 0.104457 | 5.2% |
| Top-K | 9 | 0.332569 | 0.263112 | 0.069457 | 3.4% |
| Sets | 2 | 0.050485 | 0.036130 | 0.014354 | 0.7% |
| Windows | 1 | 0.012739 | 0.004359 | 0.008380 | 0.4% |
| **All common answers** | 109 | 4.315216 | 2.293637 | 2.021579 | 100.0% |

## ShardLoom query time by family

Each statement appears once. Engine time covers prepared query execution, including
input reads, decoding, operators, output construction, validation and certification.
A join in a TPC-H statement stays in TPC-H. The rows group whole queries.
Share uses the common cohort’s total engine time. The four time components
add to SQL through Arrow before rounding. Session setup is separate.

| Query family | Cases | Engine share | SQL declaration, s | Engine, s | Other collect, s | Arrow, s | SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| TPC-H | 21 | 37.08% | 0.004134 | 1.424339 | 0.051270 | 0.001848 | 1.481590 |
| Joins | 24 | 20.68% | 0.003435 | 0.794221 | 0.045240 | 0.001592 | 0.844488 |
| Grouping | 24 | 18.54% | 0.008411 | 0.712149 | 0.015136 | 0.058476 | 0.794171 |
| Top-K | 9 | 8.45% | 0.001155 | 0.324460 | 0.006178 | 0.000775 | 0.332569 |
| Wide scans | 4 | 6.35% | 0.005685 | 0.243762 | 0.005836 | 0.056487 | 0.311770 |
| Filters | 10 | 3.43% | 0.001652 | 0.131871 | 0.005535 | 0.000635 | 0.139693 |
| Lookups | 9 | 2.39% | 0.016218 | 0.091692 | 0.012754 | 0.165404 | 0.286068 |
| Distinct | 5 | 1.51% | 0.000640 | 0.058063 | 0.002613 | 0.000327 | 0.061643 |
| Sets | 2 | 1.27% | 0.000296 | 0.048926 | 0.001142 | 0.000121 | 0.050485 |
| Windows | 1 | 0.31% | 0.000161 | 0.011959 | 0.000561 | 0.000058 | 0.012739 |
| **All common answers** | 109 | 100.00% | 0.041786 | 3.841443 | 0.146264 | 0.285723 | 4.315216 |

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
| Standard (80) | 2.482355 | 1.686237 | 2.184582 | 1.813931 |
| TPC-H (21) | 1.481590 | 0.552114 | 0.697298 | 0.739641 |
| Constrained (8) | 0.351271 | 0.302932 | 0.346990 | 0.393777 |

## Query families on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H (21) | 1.481590 | 0.552114 | 0.697298 | 0.739641 |
| Joins (24) | 0.844488 | 0.488573 | 0.541368 | 0.469454 |
| Grouping (24) | 0.794171 | 0.628147 | 0.714763 | 0.756354 |
| Top-K (9) | 0.332569 | 0.259313 | 0.410632 | 0.390498 |
| Wide scans (4) | 0.311770 | 0.245560 | 0.386887 | 0.254965 |
| Lookups (9) | 0.286068 | 0.194148 | 0.226643 | 0.143170 |
| Filters (10) | 0.139693 | 0.065741 | 0.089436 | 0.086885 |
| Distinct (5) | 0.061643 | 0.062900 | 0.094539 | 0.057761 |
| Sets (2) | 0.050485 | 0.040427 | 0.061786 | 0.039111 |
| Windows (1) | 0.012739 | 0.004359 | 0.005518 | 0.009512 |

## Original categories on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H query workload (21) | 1.481590 | 0.552114 | 0.697298 | 0.739641 |
| Distribution sensitivity (33) | 0.914454 | 0.697738 | 0.805437 | 0.632589 |
| Join scale & fanout (16) | 0.602545 | 0.349980 | 0.400698 | 0.338066 |
| Projection & width (12) | 0.485848 | 0.436603 | 0.714045 | 0.591200 |
| Constrained memory (8) | 0.351271 | 0.302932 | 0.346990 | 0.393777 |
| Event analytics mix (11) | 0.262639 | 0.102966 | 0.135910 | 0.143847 |
| Operational BI mix (8) | 0.216869 | 0.098949 | 0.128492 | 0.108228 |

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
| SQL through Arrow | 4.341663 | 4.591778 | 0.250116 |
| Including session setup | 4.511398 | 4.793387 | 0.281989 |

**Drop** on the SQL-through-Arrow total.
