## ShardLoom by input on the same build

File preparation is separate. Only the full Parquet workflow determines retention.

| Clock in seconds, 111 calls | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014578 | 0.014637 | 0.014706 | 0.014636 |
| Context creation | 0.157608 | 0.156855 | 0.156972 | 0.156951 |
| Registration | 0.000900 | 0.000899 | 0.000889 | 0.000898 |
| Session setup | 0.173086 | 0.172391 | 0.172567 | 0.172484 |
| SQL declaration | 0.043412 | 0.045604 | 0.043159 | 0.043261 |
| Engine execution | 4.996944 | 8.333757 | 7.161393 | 4.611631 |
| Other work inside `collect()` | 0.084733 | 0.205446 | 0.075166 | 0.069514 |
| Public `collect()` | 5.081678 | 8.539203 | 7.236559 | 4.681145 |
| Arrow export | 0.281087 | 0.272791 | 0.276143 | 0.287862 |
| Execution through Arrow | 5.362764 | 8.811995 | 7.512703 | 4.969006 |
| **SQL through Arrow** | 5.406176 | 8.857598 | 7.555862 | 5.012268 |
| **With session setup** | 5.579263 | 9.029989 | 7.728429 | 5.184752 |

### Engine execution by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.078429 | 0.485438 | 0.316817 | 0.207265 |
| Filters | 10 | 0.130349 | 0.269116 | 0.159084 | 0.082101 |
| Grouping | 25 | 0.760552 | 1.193153 | 1.171855 | 0.768939 |
| Distinct | 5 | 0.058779 | 0.088356 | 0.061157 | 0.039371 |
| Top-K | 9 | 0.329585 | 0.585227 | 0.950799 | 0.450025 |
| Joins | 24 | 1.147180 | 2.290313 | 1.393606 | 1.048991 |
| Sets | 2 | 0.050647 | 0.057334 | 0.049015 | 0.028419 |
| Windows | 1 | 0.011881 | 0.043318 | 0.015277 | 0.014176 |
| Wide scans | 4 | 0.302110 | 0.000703 | 0.453630 | 0.136421 |
| TPC-H | 22 | 2.127433 | 3.320799 | 2.590154 | 1.835922 |

### SQL through Arrow by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.241736 | 0.660391 | 0.472848 | 0.372795 |
| Filters | 10 | 0.138096 | 0.284281 | 0.165916 | 0.088674 |
| Grouping | 25 | 0.830987 | 1.280421 | 1.240235 | 0.839503 |
| Distinct | 5 | 0.062199 | 0.095472 | 0.064181 | 0.042263 |
| Top-K | 9 | 0.337663 | 0.610295 | 0.957509 | 0.456109 |
| Joins | 24 | 1.166503 | 2.326099 | 1.410888 | 1.065693 |
| Sets | 2 | 0.052240 | 0.060287 | 0.050420 | 0.030312 |
| Windows | 1 | 0.012649 | 0.044799 | 0.016042 | 0.014807 |
| Wide scans | 4 | 0.355906 | 0.066247 | 0.507702 | 0.188487 |
| TPC-H | 22 | 2.208198 | 3.429306 | 2.670121 | 1.913624 |

## Matched answers on local inputs and saved competitors (109)

| Clock in seconds | ShardLoom Parquet | ShardLoom Direct Vortex | ShardLoom ORC | ShardLoom Arrow IPC | Polars Parquet | DuckDB Parquet | DataFusion Parquet |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Imports | 0.014578 | 0.014637 | 0.014706 | 0.014636 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.157608 | 0.156855 | 0.156972 | 0.156951 | 0.000368 | 0.052136 | 0.002136 |
| Registration | 0.000900 | 0.000899 | 0.000889 | 0.000898 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.173086 | 0.172391 | 0.172567 | 0.172484 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.038538 | 0.040583 | 0.038314 | 0.038416 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 4.614648 | 7.804467 | 6.692526 | 4.240183 | — | — | — |
| Other work inside `collect()` | 0.081622 | 0.200050 | 0.072231 | 0.066705 | — | — | — |
| Public `collect()` | 4.696270 | 8.004516 | 6.764756 | 4.306888 | 2.318495 | — | — |
| Arrow export | 0.232588 | 0.226067 | 0.227452 | 0.239363 | 0.214507 | — | — |
| Execution through Arrow | 4.928857 | 8.230583 | 6.992208 | 4.546251 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 4.967395 | 8.271166 | 7.030522 | 4.584668 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 5.140481 | 8.443557 | 7.203089 | 4.757152 | 2.863094 | 3.470457 | 3.330499 |

## Local Parquet timing on 109 common answers

| Clock in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014578 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.157608 | 0.000368 | 0.052136 | 0.002136 |
| Parquet registration | 0.000900 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.173086 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.038538 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 4.614648 | — | — | — |
| Other work inside `collect()` | 0.081622 | — | — | — |
| Public `collect()` | 4.696270 | 2.318495 | — | — |
| Arrow export | 0.232588 | 0.214507 | — | — |
| Execution through Arrow | 4.928857 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 4.967395 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 5.140481 | 2.863094 | 3.470457 | 3.330499 |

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
| Selective joins and late payloads | 11 | 1.319817 | 0.332927 | 0.986890 | 36.9% |
| Direct joins, outer joins and fanout | 22 | 0.861440 | 0.429731 | 0.431709 | 16.1% |
| Repeated inputs and subqueries | 9 | 0.527568 | 0.192092 | 0.335476 | 12.5% |
| Grouping and DISTINCT | 30 | 0.914708 | 0.638792 | 0.275917 | 10.3% |
| Lookups and filters | 19 | 0.379832 | 0.158682 | 0.221150 | 8.3% |
| Decimal and conditional reductions | 2 | 0.205572 | 0.032820 | 0.172753 | 6.5% |
| Wide scans | 4 | 0.355906 | 0.204993 | 0.150913 | 5.6% |
| Top-K | 9 | 0.337663 | 0.263112 | 0.074551 | 2.8% |
| Sets | 2 | 0.052240 | 0.036130 | 0.016110 | 0.6% |
| Windows | 1 | 0.012649 | 0.004359 | 0.008290 | 0.3% |
| **All common answers** | 109 | 4.967395 | 2.293637 | 2.673758 | 100.0% |

## ShardLoom query time by family

Each statement appears once. Engine time covers prepared query execution, including
input reads, decoding, operators, output construction, validation and certification.
A join in a TPC-H statement stays in TPC-H. The rows group whole queries.
Share uses the common cohort’s total engine time. The four time components
add to SQL through Arrow before rounding. Session setup is separate.

| Query family | Cases | Engine share | SQL declaration, s | Engine, s | Other collect, s | Arrow, s | SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| TPC-H | 21 | 38.60% | 0.004006 | 1.781078 | 0.019178 | 0.001851 | 1.806112 |
| Joins | 24 | 24.86% | 0.003326 | 1.147180 | 0.014428 | 0.001569 | 1.166503 |
| Grouping | 24 | 15.70% | 0.007752 | 0.724611 | 0.014753 | 0.047175 | 0.794291 |
| Top-K | 9 | 7.14% | 0.001120 | 0.329585 | 0.006212 | 0.000745 | 0.337663 |
| Wide scans | 4 | 6.55% | 0.005130 | 0.302110 | 0.005499 | 0.043166 | 0.355906 |
| Filters | 10 | 2.82% | 0.001524 | 0.130349 | 0.005577 | 0.000646 | 0.138096 |
| Lookups | 9 | 1.70% | 0.014623 | 0.078429 | 0.011723 | 0.136961 | 0.241736 |
| Distinct | 5 | 1.27% | 0.000606 | 0.058779 | 0.002513 | 0.000301 | 0.062199 |
| Sets | 2 | 1.10% | 0.000297 | 0.050647 | 0.001182 | 0.000115 | 0.052240 |
| Windows | 1 | 0.26% | 0.000153 | 0.011881 | 0.000558 | 0.000058 | 0.012649 |
| **All common answers** | 109 | 100.00% | 0.038538 | 4.614648 | 0.081622 | 0.232588 | 4.967395 |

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
| Standard (80) | 2.826829 | 1.686237 | 2.184582 | 1.813931 |
| TPC-H (21) | 1.806112 | 0.552114 | 0.697298 | 0.739641 |
| Constrained (8) | 0.334454 | 0.302932 | 0.346990 | 0.393777 |

## Query families on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H (21) | 1.806112 | 0.552114 | 0.697298 | 0.739641 |
| Joins (24) | 1.166503 | 0.488573 | 0.541368 | 0.469454 |
| Grouping (24) | 0.794291 | 0.628147 | 0.714763 | 0.756354 |
| Wide scans (4) | 0.355906 | 0.245560 | 0.386887 | 0.254965 |
| Top-K (9) | 0.337663 | 0.259313 | 0.410632 | 0.390498 |
| Lookups (9) | 0.241736 | 0.194148 | 0.226643 | 0.143170 |
| Filters (10) | 0.138096 | 0.065741 | 0.089436 | 0.086885 |
| Distinct (5) | 0.062199 | 0.062900 | 0.094539 | 0.057761 |
| Sets (2) | 0.052240 | 0.040427 | 0.061786 | 0.039111 |
| Windows (1) | 0.012649 | 0.004359 | 0.005518 | 0.009512 |

## Original categories on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H query workload (21) | 1.806112 | 0.552114 | 0.697298 | 0.739641 |
| Join scale & fanout (16) | 0.929796 | 0.349980 | 0.400698 | 0.338066 |
| Distribution sensitivity (33) | 0.882593 | 0.697738 | 0.805437 | 0.632589 |
| Projection & width (12) | 0.530571 | 0.436603 | 0.714045 | 0.591200 |
| Constrained memory (8) | 0.334454 | 0.302932 | 0.346990 | 0.393777 |
| Event analytics mix (11) | 0.265242 | 0.102966 | 0.135910 | 0.143847 |
| Operational BI mix (8) | 0.218627 | 0.098949 | 0.128492 | 0.108228 |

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
| SQL through Arrow | 5.492456 | 5.406176 | -0.086280 |
| Including session setup | 5.666162 | 5.579263 | -0.086899 |

**Retain** on the SQL-through-Arrow total.
