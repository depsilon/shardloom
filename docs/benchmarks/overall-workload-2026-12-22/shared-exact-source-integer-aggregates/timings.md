## ShardLoom by input on the same build

File preparation is separate. Only the full Parquet workflow determines retention.

| Clock in seconds, 111 calls | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014412 | 0.014367 | 0.014524 | 0.014635 |
| Context creation | 0.154680 | 0.156072 | 0.156039 | 0.157131 |
| Registration | 0.000905 | 0.000897 | 0.000894 | 0.000897 |
| Session setup | 0.169996 | 0.171336 | 0.171457 | 0.172662 |
| SQL declaration | 0.043016 | 0.044433 | 0.043419 | 0.042764 |
| Engine execution | 4.215122 | 6.968995 | 5.629315 | 3.615513 |
| Other work inside `collect()` | 0.083036 | 0.204860 | 0.074130 | 0.068611 |
| Public `collect()` | 4.298158 | 7.173855 | 5.703445 | 3.684125 |
| Arrow export | 0.267834 | 0.269090 | 0.272754 | 0.281720 |
| Execution through Arrow | 4.565992 | 7.442945 | 5.976198 | 3.965845 |
| **SQL through Arrow** | 4.609008 | 7.487379 | 6.019617 | 4.008609 |
| **With session setup** | 4.779004 | 7.658714 | 6.191074 | 4.181271 |

### Engine execution by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.076182 | 0.483496 | 0.322603 | 0.197466 |
| Filters | 10 | 0.129057 | 0.266531 | 0.158184 | 0.082845 |
| Grouping | 25 | 0.732673 | 1.142229 | 1.020342 | 0.676603 |
| Distinct | 5 | 0.057069 | 0.088580 | 0.060407 | 0.038106 |
| Top-K | 9 | 0.311868 | 0.575423 | 0.804881 | 0.296038 |
| Joins | 24 | 0.911825 | 1.614893 | 1.113044 | 0.822204 |
| Sets | 2 | 0.049352 | 0.057917 | 0.048426 | 0.028839 |
| Windows | 1 | 0.011842 | 0.042584 | 0.013675 | 0.014496 |
| Wide scans | 4 | 0.298056 | 0.000702 | 0.000417 | 0.130738 |
| TPC-H | 22 | 1.637198 | 2.696639 | 2.087336 | 1.328178 |

### SQL through Arrow by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.228676 | 0.657119 | 0.479826 | 0.358993 |
| Filters | 10 | 0.136521 | 0.281217 | 0.164968 | 0.089451 |
| Grouping | 25 | 0.802001 | 1.227628 | 1.089012 | 0.746261 |
| Distinct | 5 | 0.060573 | 0.095794 | 0.063406 | 0.041023 |
| Top-K | 9 | 0.319817 | 0.600459 | 0.811600 | 0.301980 |
| Joins | 24 | 0.930580 | 1.650392 | 1.130005 | 0.838499 |
| Sets | 2 | 0.050889 | 0.060856 | 0.049755 | 0.030677 |
| Windows | 1 | 0.012576 | 0.044050 | 0.014331 | 0.015131 |
| Wide scans | 4 | 0.351163 | 0.066612 | 0.052423 | 0.182253 |
| TPC-H | 22 | 1.716212 | 2.803251 | 2.164292 | 1.404341 |

## Matched answers on local inputs and saved competitors (109)

| Clock in seconds | ShardLoom Parquet | ShardLoom Direct Vortex | ShardLoom ORC | ShardLoom Arrow IPC | Polars Parquet | DuckDB Parquet | DataFusion Parquet |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Imports | 0.014412 | 0.014367 | 0.014524 | 0.014635 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.154680 | 0.156072 | 0.156039 | 0.157131 | 0.000368 | 0.052136 | 0.002136 |
| Registration | 0.000905 | 0.000897 | 0.000894 | 0.000897 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.169996 | 0.171336 | 0.171457 | 0.172662 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.038208 | 0.039648 | 0.038622 | 0.038024 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 4.011646 | 6.669712 | 5.358413 | 3.425188 | — | — | — |
| Other work inside `collect()` | 0.079973 | 0.199407 | 0.071197 | 0.065841 | — | — | — |
| Public `collect()` | 4.091619 | 6.869119 | 5.429610 | 3.491028 | 2.318495 | — | — |
| Arrow export | 0.220695 | 0.224277 | 0.226860 | 0.234534 | 0.214507 | — | — |
| Execution through Arrow | 4.312314 | 7.093396 | 5.656470 | 3.725562 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 4.350522 | 7.133045 | 5.695092 | 3.763587 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 4.520519 | 7.304380 | 5.866549 | 3.936249 | 2.863094 | 3.470457 | 3.330499 |

## Local Parquet timing on 109 common answers

| Clock in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014412 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.154680 | 0.000368 | 0.052136 | 0.002136 |
| Parquet registration | 0.000905 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.169996 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.038208 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 4.011646 | — | — | — |
| Other work inside `collect()` | 0.079973 | — | — | — |
| Public `collect()` | 4.091619 | 2.318495 | — | — |
| Arrow export | 0.220695 | 0.214507 | — | — |
| Execution through Arrow | 4.312314 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 4.350522 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 4.520519 | 2.863094 | 3.470457 | 3.330499 |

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
| Selective joins and late payloads | 11 | 1.021832 | 0.332927 | 0.688905 | 33.5% |
| Direct joins, outer joins and fanout | 22 | 0.734401 | 0.429731 | 0.304670 | 14.8% |
| Repeated inputs and subqueries | 9 | 0.458940 | 0.192092 | 0.266848 | 13.0% |
| Grouping and DISTINCT | 30 | 0.876432 | 0.638792 | 0.237640 | 11.6% |
| Lookups and filters | 19 | 0.365197 | 0.158682 | 0.206514 | 10.0% |
| Wide scans | 4 | 0.351163 | 0.204993 | 0.146170 | 7.1% |
| Decimal and conditional reductions | 2 | 0.159275 | 0.032820 | 0.126456 | 6.1% |
| Top-K | 9 | 0.319817 | 0.263112 | 0.056706 | 2.8% |
| Sets | 2 | 0.050889 | 0.036130 | 0.014759 | 0.7% |
| Windows | 1 | 0.012576 | 0.004359 | 0.008217 | 0.4% |
| **All common answers** | 109 | 4.350522 | 2.293637 | 2.056885 | 100.0% |

## ShardLoom query time by family

Each statement appears once. Engine time covers prepared query execution, including
input reads, decoding, operators, output construction, validation and certification.
A join in a TPC-H statement stays in TPC-H. The rows group whole queries.
Share uses the common cohort’s total engine time. The four time components
add to SQL through Arrow before rounding. Session setup is separate.

| Query family | Cases | Engine share | SQL declaration, s | Engine, s | Other collect, s | Arrow, s | SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| TPC-H | 21 | 36.57% | 0.003921 | 1.467089 | 0.018952 | 0.001808 | 1.491770 |
| Joins | 24 | 22.73% | 0.003315 | 0.911825 | 0.013987 | 0.001453 | 0.930580 |
| Grouping | 24 | 17.43% | 0.007816 | 0.699306 | 0.014483 | 0.046352 | 0.767956 |
| Top-K | 9 | 7.77% | 0.001106 | 0.311868 | 0.006110 | 0.000734 | 0.319817 |
| Wide scans | 4 | 7.43% | 0.004985 | 0.298056 | 0.005383 | 0.042739 | 0.351163 |
| Filters | 10 | 3.22% | 0.001473 | 0.129057 | 0.005383 | 0.000608 | 0.136521 |
| Lookups | 9 | 1.90% | 0.014517 | 0.076182 | 0.011458 | 0.126518 | 0.228676 |
| Distinct | 5 | 1.42% | 0.000636 | 0.057069 | 0.002559 | 0.000310 | 0.060573 |
| Sets | 2 | 1.23% | 0.000292 | 0.049352 | 0.001125 | 0.000121 | 0.050889 |
| Windows | 1 | 0.30% | 0.000147 | 0.011842 | 0.000534 | 0.000053 | 0.012576 |
| **All common answers** | 109 | 100.00% | 0.038208 | 4.011646 | 0.079973 | 0.220695 | 4.350522 |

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
| Standard (80) | 2.544453 | 1.686237 | 2.184582 | 1.813931 |
| TPC-H (21) | 1.491770 | 0.552114 | 0.697298 | 0.739641 |
| Constrained (8) | 0.314299 | 0.302932 | 0.346990 | 0.393777 |

## Query families on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H (21) | 1.491770 | 0.552114 | 0.697298 | 0.739641 |
| Joins (24) | 0.930580 | 0.488573 | 0.541368 | 0.469454 |
| Grouping (24) | 0.767956 | 0.628147 | 0.714763 | 0.756354 |
| Wide scans (4) | 0.351163 | 0.245560 | 0.386887 | 0.254965 |
| Top-K (9) | 0.319817 | 0.259313 | 0.410632 | 0.390498 |
| Lookups (9) | 0.228676 | 0.194148 | 0.226643 | 0.143170 |
| Filters (10) | 0.136521 | 0.065741 | 0.089436 | 0.086885 |
| Distinct (5) | 0.060573 | 0.062900 | 0.094539 | 0.057761 |
| Sets (2) | 0.050889 | 0.040427 | 0.061786 | 0.039111 |
| Windows (1) | 0.012576 | 0.004359 | 0.005518 | 0.009512 |

## Original categories on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H query workload (21) | 1.491770 | 0.552114 | 0.697298 | 0.739641 |
| Distribution sensitivity (33) | 0.853306 | 0.697738 | 0.805437 | 0.632589 |
| Join scale & fanout (16) | 0.708195 | 0.349980 | 0.400698 | 0.338066 |
| Projection & width (12) | 0.515763 | 0.436603 | 0.714045 | 0.591200 |
| Constrained memory (8) | 0.314299 | 0.302932 | 0.346990 | 0.393777 |
| Event analytics mix (11) | 0.255554 | 0.102966 | 0.135910 | 0.143847 |
| Operational BI mix (8) | 0.211636 | 0.098949 | 0.128492 | 0.108228 |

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
| SQL through Arrow | 4.630555 | 4.609008 | -0.021547 |
| Including session setup | 4.803598 | 4.779004 | -0.024593 |

**Retain** on the SQL-through-Arrow total.
