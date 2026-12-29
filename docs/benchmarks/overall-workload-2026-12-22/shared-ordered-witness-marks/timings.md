## ShardLoom by input on the same build

File preparation is separate. Only the full Parquet workflow determines retention.

| Clock in seconds, 111 calls | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014688 | 0.014600 | 0.014800 | 0.014778 |
| Context creation | 0.156873 | 0.155915 | 0.157745 | 0.158165 |
| Registration | 0.000885 | 0.000887 | 0.000919 | 0.000909 |
| Session setup | 0.172446 | 0.171402 | 0.173464 | 0.173852 |
| SQL declaration | 0.043375 | 0.045273 | 0.042867 | 0.043701 |
| Engine execution | 4.581885 | 7.868755 | 6.496327 | 3.997446 |
| Other work inside `collect()` | 0.084467 | 0.207017 | 0.074796 | 0.069788 |
| Public `collect()` | 4.666353 | 8.075772 | 6.571123 | 4.067235 |
| Arrow export | 0.273278 | 0.270259 | 0.275530 | 0.281168 |
| Execution through Arrow | 4.939631 | 8.346031 | 6.846653 | 4.348403 |
| **SQL through Arrow** | 4.983006 | 8.391304 | 6.889520 | 4.392104 |
| **With session setup** | 5.155452 | 8.562705 | 7.062984 | 4.565956 |

### Engine execution by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.077135 | 0.473881 | 0.317126 | 0.200942 |
| Filters | 10 | 0.129191 | 0.268376 | 0.159966 | 0.083615 |
| Grouping | 25 | 0.717936 | 1.160721 | 1.023755 | 0.682986 |
| Distinct | 5 | 0.057634 | 0.089755 | 0.061366 | 0.039154 |
| Top-K | 9 | 0.313996 | 0.579412 | 0.810768 | 0.301437 |
| Joins | 24 | 0.919273 | 2.089461 | 1.117973 | 0.817274 |
| Sets | 2 | 0.049909 | 0.055690 | 0.048071 | 0.028991 |
| Windows | 1 | 0.011948 | 0.043513 | 0.013756 | 0.014692 |
| Wide scans | 4 | 0.297740 | 0.000717 | 0.452249 | 0.126378 |
| TPC-H | 22 | 2.007125 | 3.107228 | 2.491296 | 1.701976 |

### SQL through Arrow by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.235877 | 0.647583 | 0.471972 | 0.361656 |
| Filters | 10 | 0.136783 | 0.283268 | 0.166777 | 0.090286 |
| Grouping | 25 | 0.786755 | 1.246755 | 1.095108 | 0.753197 |
| Distinct | 5 | 0.061059 | 0.096754 | 0.064430 | 0.042076 |
| Top-K | 9 | 0.321962 | 0.604673 | 0.817481 | 0.307437 |
| Joins | 24 | 0.938509 | 2.125528 | 1.135126 | 0.833879 |
| Sets | 2 | 0.051443 | 0.058682 | 0.049405 | 0.030858 |
| Windows | 1 | 0.012710 | 0.045007 | 0.014449 | 0.015330 |
| Wide scans | 4 | 0.350921 | 0.067106 | 0.504426 | 0.178157 |
| TPC-H | 22 | 2.086988 | 3.215948 | 2.570346 | 1.779230 |

## Matched answers on local inputs and saved competitors (109)

| Clock in seconds | ShardLoom Parquet | ShardLoom Direct Vortex | ShardLoom ORC | ShardLoom Arrow IPC | Polars Parquet | DuckDB Parquet | DataFusion Parquet |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Imports | 0.014688 | 0.014600 | 0.014800 | 0.014778 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.156873 | 0.155915 | 0.157745 | 0.158165 | 0.000368 | 0.052136 | 0.002136 |
| Registration | 0.000885 | 0.000887 | 0.000919 | 0.000909 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.172446 | 0.171402 | 0.173464 | 0.173852 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.038285 | 0.040505 | 0.038076 | 0.038549 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 4.273320 | 7.420568 | 6.112753 | 3.705551 | — | — | — |
| Other work inside `collect()` | 0.081336 | 0.201511 | 0.071820 | 0.066763 | — | — | — |
| Public `collect()` | 4.354656 | 7.622079 | 6.184573 | 3.772314 | 2.318495 | — | — |
| Arrow export | 0.225727 | 0.223740 | 0.227411 | 0.233516 | 0.214507 | — | — |
| Execution through Arrow | 4.580382 | 7.845819 | 6.411984 | 4.005830 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 4.618667 | 7.886324 | 6.450060 | 4.044379 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 4.791114 | 8.057725 | 6.623524 | 4.218230 | 2.863094 | 3.470457 | 3.330499 |

## Local Parquet timing on 109 common answers

| Clock in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014688 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.156873 | 0.000368 | 0.052136 | 0.002136 |
| Parquet registration | 0.000885 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.172446 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.038285 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 4.273320 | — | — | — |
| Other work inside `collect()` | 0.081336 | — | — | — |
| Public `collect()` | 4.354656 | 2.318495 | — | — |
| Arrow export | 0.225727 | 0.214507 | — | — |
| Execution through Arrow | 4.580382 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 4.618667 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 4.791114 | 2.863094 | 3.470457 | 3.330499 |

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
| Selective joins and late payloads | 11 | 1.180280 | 0.332927 | 0.847354 | 36.4% |
| Repeated inputs and subqueries | 9 | 0.517500 | 0.192092 | 0.325408 | 14.0% |
| Direct joins, outer joins and fanout | 22 | 0.743852 | 0.429731 | 0.314121 | 13.5% |
| Grouping and DISTINCT | 30 | 0.861563 | 0.638792 | 0.222771 | 9.6% |
| Lookups and filters | 19 | 0.372660 | 0.158682 | 0.213978 | 9.2% |
| Decimal and conditional reductions | 2 | 0.205777 | 0.032820 | 0.172957 | 7.4% |
| Wide scans | 4 | 0.350921 | 0.204993 | 0.145928 | 6.3% |
| Top-K | 9 | 0.321962 | 0.263112 | 0.058851 | 2.5% |
| Sets | 2 | 0.051443 | 0.036130 | 0.015312 | 0.7% |
| Windows | 1 | 0.012710 | 0.004359 | 0.008350 | 0.4% |
| **All common answers** | 109 | 4.618667 | 2.293637 | 2.325030 | 100.0% |

## ShardLoom query time by family

Each statement appears once. Engine time covers prepared query execution, including
input reads, decoding, operators, output construction, validation and certification.
A join in a TPC-H statement stays in TPC-H. The rows group whole queries.
Share uses the common cohort’s total engine time. The four time components
add to SQL through Arrow before rounding. Session setup is separate.

| Query family | Cases | Engine share | SQL declaration, s | Engine, s | Other collect, s | Arrow, s | SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| TPC-H | 21 | 40.53% | 0.003946 | 1.732041 | 0.019042 | 0.001846 | 1.756876 |
| Joins | 24 | 21.51% | 0.003359 | 0.919273 | 0.014333 | 0.001543 | 0.938509 |
| Grouping | 24 | 16.02% | 0.007688 | 0.684454 | 0.014712 | 0.045674 | 0.752529 |
| Top-K | 9 | 7.35% | 0.001100 | 0.313996 | 0.006129 | 0.000738 | 0.321962 |
| Wide scans | 4 | 6.97% | 0.004998 | 0.297740 | 0.005536 | 0.042647 | 0.350921 |
| Filters | 10 | 3.02% | 0.001492 | 0.129191 | 0.005486 | 0.000614 | 0.136783 |
| Lookups | 9 | 1.81% | 0.014679 | 0.077135 | 0.011857 | 0.132205 | 0.235877 |
| Distinct | 5 | 1.35% | 0.000604 | 0.057634 | 0.002535 | 0.000286 | 0.061059 |
| Sets | 2 | 1.17% | 0.000267 | 0.049909 | 0.001148 | 0.000118 | 0.051443 |
| Windows | 1 | 0.28% | 0.000150 | 0.011948 | 0.000557 | 0.000054 | 0.012710 |
| **All common answers** | 109 | 100.00% | 0.038285 | 4.273320 | 0.081336 | 0.225727 | 4.618667 |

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
| Standard (80) | 2.547409 | 1.686237 | 2.184582 | 1.813931 |
| TPC-H (21) | 1.756876 | 0.552114 | 0.697298 | 0.739641 |
| Constrained (8) | 0.314382 | 0.302932 | 0.346990 | 0.393777 |

## Query families on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H (21) | 1.756876 | 0.552114 | 0.697298 | 0.739641 |
| Joins (24) | 0.938509 | 0.488573 | 0.541368 | 0.469454 |
| Grouping (24) | 0.752529 | 0.628147 | 0.714763 | 0.756354 |
| Wide scans (4) | 0.350921 | 0.245560 | 0.386887 | 0.254965 |
| Top-K (9) | 0.321962 | 0.259313 | 0.410632 | 0.390498 |
| Lookups (9) | 0.235877 | 0.194148 | 0.226643 | 0.143170 |
| Filters (10) | 0.136783 | 0.065741 | 0.089436 | 0.086885 |
| Distinct (5) | 0.061059 | 0.062900 | 0.094539 | 0.057761 |
| Sets (2) | 0.051443 | 0.040427 | 0.061786 | 0.039111 |
| Windows (1) | 0.012710 | 0.004359 | 0.005518 | 0.009512 |

## Original categories on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H query workload (21) | 1.756876 | 0.552114 | 0.697298 | 0.739641 |
| Distribution sensitivity (33) | 0.842971 | 0.697738 | 0.805437 | 0.632589 |
| Join scale & fanout (16) | 0.714370 | 0.349980 | 0.400698 | 0.338066 |
| Projection & width (12) | 0.517050 | 0.436603 | 0.714045 | 0.591200 |
| Constrained memory (8) | 0.314382 | 0.302932 | 0.346990 | 0.393777 |
| Event analytics mix (11) | 0.261168 | 0.102966 | 0.135910 | 0.143847 |
| Operational BI mix (8) | 0.211850 | 0.098949 | 0.128492 | 0.108228 |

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
| SQL through Arrow | 5.025452 | 4.983006 | -0.042446 |
| Including session setup | 5.199967 | 5.155452 | -0.044515 |

**Retain** on the SQL-through-Arrow total.
