# Informational timing observation

No performance decision was requested.

## ShardLoom by input on the same build

This is an informational observation. File preparation is separate.

| Clock in seconds, 111 calls | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.017556 | 0.017746 | 0.017720 | 0.017472 |
| Context creation | 0.190732 | 0.188961 | 0.185953 | 0.185436 |
| Registration | 0.000913 | 0.000906 | 0.000900 | 0.000896 |
| Session setup | 0.209202 | 0.207613 | 0.204573 | 0.203803 |
| SQL declaration | 0.051147 | 0.050609 | 0.047466 | 0.047425 |
| Engine execution | 4.388449 | 7.402211 | 5.379275 | 6.915969 |
| Other work inside `collect()` | 0.305038 | 0.263951 | 0.266052 | 0.239352 |
| Public `collect()` | 4.693488 | 7.666162 | 5.645327 | 7.155322 |
| Arrow export | 0.351576 | 0.351568 | 0.348712 | 0.344732 |
| Execution through Arrow | 5.045064 | 8.017730 | 5.994039 | 7.500054 |
| **SQL through Arrow** | 5.096211 | 8.068339 | 6.041505 | 7.547479 |
| **With session setup** | 5.305412 | 8.275952 | 6.246078 | 7.751283 |

### Engine execution by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.110843 | 0.554507 | 0.310708 | 0.915418 |
| Filters | 10 | 0.150114 | 0.296617 | 0.161976 | 0.241873 |
| Grouping | 25 | 0.807614 | 1.173921 | 1.026525 | 1.147231 |
| Distinct | 5 | 0.069276 | 0.091077 | 0.062969 | 0.095502 |
| Top-K | 9 | 0.384626 | 0.617168 | 0.793305 | 0.851274 |
| Joins | 24 | 0.876105 | 1.613198 | 0.945295 | 1.141146 |
| Sets | 2 | 0.059787 | 0.059490 | 0.048336 | 0.053373 |
| Windows | 1 | 0.012814 | 0.043639 | 0.013782 | 0.048226 |
| Wide scans | 4 | 0.242800 | 0.000840 | 0.000416 | 0.487614 |
| TPC-H | 22 | 1.674471 | 2.951754 | 2.015965 | 1.934312 |

### SQL through Arrow by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.327458 | 0.770334 | 0.525354 | 1.116839 |
| Filters | 10 | 0.169350 | 0.311240 | 0.179006 | 0.255500 |
| Grouping | 25 | 0.938920 | 1.275255 | 1.144377 | 1.250703 |
| Distinct | 5 | 0.086981 | 0.098209 | 0.078167 | 0.105826 |
| Top-K | 9 | 0.410835 | 0.641905 | 0.806824 | 0.864041 |
| Joins | 24 | 0.949158 | 1.684197 | 1.012720 | 1.205854 |
| Sets | 2 | 0.064370 | 0.062408 | 0.050361 | 0.070846 |
| Windows | 1 | 0.017561 | 0.045119 | 0.018392 | 0.051111 |
| Wide scans | 4 | 0.316125 | 0.082335 | 0.069766 | 0.557967 |
| TPC-H | 22 | 1.815454 | 3.097337 | 2.156538 | 2.068792 |

## Matched answers on local inputs and saved competitors (109)

| Clock in seconds | ShardLoom Parquet | ShardLoom Direct Vortex | ShardLoom ORC | ShardLoom Arrow IPC | Polars Parquet | DuckDB Parquet | DataFusion Parquet |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Imports | 0.017556 | 0.017746 | 0.017720 | 0.017472 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.190732 | 0.188961 | 0.185953 | 0.185436 | 0.000368 | 0.052136 | 0.002136 |
| Registration | 0.000913 | 0.000906 | 0.000900 | 0.000896 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.209202 | 0.207613 | 0.204573 | 0.203803 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.045641 | 0.044952 | 0.042134 | 0.042029 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 4.184051 | 7.086392 | 5.119443 | 6.685786 | — | — | — |
| Other work inside `collect()` | 0.298202 | 0.257924 | 0.258614 | 0.235742 | — | — | — |
| Public `collect()` | 4.482253 | 7.344317 | 5.378057 | 6.921527 | 2.318495 | — | — |
| Arrow export | 0.291384 | 0.291373 | 0.289733 | 0.286297 | 0.214507 | — | — |
| Execution through Arrow | 4.773637 | 7.635690 | 5.667789 | 7.207824 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 4.819278 | 7.680642 | 5.709923 | 7.249853 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 5.028480 | 7.888255 | 5.914496 | 7.453657 | 2.863094 | 3.470457 | 3.330499 |

## Local Parquet timing on 109 common answers

| Clock in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.017556 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.190732 | 0.000368 | 0.052136 | 0.002136 |
| Parquet registration | 0.000913 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.209202 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.045641 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 4.184051 | — | — | — |
| Other work inside `collect()` | 0.298202 | — | — | — |
| Public `collect()` | 4.482253 | 2.318495 | — | — |
| Arrow export | 0.291384 | 0.214507 | — | — |
| Execution through Arrow | 4.773637 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 4.819278 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 5.028480 | 2.863094 | 3.470457 | 3.330499 |

SQL through Arrow includes declaration, collection and export.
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
| Selective joins and late payloads | 11 | 0.952848 | 0.332927 | 0.619922 | 24.5% |
| Direct joins, outer joins and fanout | 22 | 0.856421 | 0.429731 | 0.426690 | 16.9% |
| Grouping and DISTINCT | 30 | 1.031019 | 0.638792 | 0.392227 | 15.5% |
| Lookups and filters | 19 | 0.496808 | 0.158682 | 0.338126 | 13.4% |
| Repeated inputs and subqueries | 9 | 0.522885 | 0.192092 | 0.330793 | 13.1% |
| Top-K | 9 | 0.410835 | 0.263112 | 0.147723 | 5.8% |
| Decimal and conditional reductions | 2 | 0.150406 | 0.032820 | 0.117586 | 4.7% |
| Wide scans | 4 | 0.316125 | 0.204993 | 0.111132 | 4.4% |
| Sets | 2 | 0.064370 | 0.036130 | 0.028240 | 1.1% |
| Windows | 1 | 0.017561 | 0.004359 | 0.013202 | 0.5% |
| **All common answers** | 109 | 4.819278 | 2.293637 | 2.525641 | 100.0% |

## ShardLoom query time by family

Each statement appears once. Engine time covers prepared query execution, including
input reads, decoding, operators, output construction, validation and certification.
A join in a TPC-H statement stays in TPC-H. The rows group whole queries.
Share uses the common cohort’s total engine time. The four time components
add to SQL through Arrow before rounding. Session setup is separate.

| Query family | Cases | Engine share | SQL declaration, s | Engine, s | Other collect, s | Arrow, s | SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| TPC-H | 21 | 36.04% | 0.004779 | 1.507901 | 0.065696 | 0.002040 | 1.580416 |
| Joins | 24 | 20.94% | 0.003708 | 0.876105 | 0.067654 | 0.001691 | 0.949158 |
| Grouping | 24 | 18.40% | 0.008907 | 0.769785 | 0.059189 | 0.059145 | 0.897025 |
| Top-K | 9 | 9.19% | 0.001359 | 0.384626 | 0.024060 | 0.000790 | 0.410835 |
| Wide scans | 4 | 5.80% | 0.005897 | 0.242800 | 0.010990 | 0.056437 | 0.316125 |
| Filters | 10 | 3.59% | 0.001718 | 0.150114 | 0.016841 | 0.000677 | 0.169350 |
| Lookups | 9 | 2.65% | 0.018094 | 0.110843 | 0.028463 | 0.170058 | 0.327458 |
| Distinct | 5 | 1.66% | 0.000681 | 0.069276 | 0.016672 | 0.000351 | 0.086981 |
| Sets | 2 | 1.43% | 0.000322 | 0.059787 | 0.004130 | 0.000131 | 0.064370 |
| Windows | 1 | 0.31% | 0.000176 | 0.012814 | 0.004507 | 0.000064 | 0.017561 |
| **All common answers** | 109 | 100.00% | 0.045641 | 4.184051 | 0.298202 | 0.291384 | 4.819278 |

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
| Standard (80) | 2.845820 | 1.686237 | 2.184582 | 1.813931 |
| TPC-H (21) | 1.580416 | 0.552114 | 0.697298 | 0.739641 |
| Constrained (8) | 0.393042 | 0.302932 | 0.346990 | 0.393777 |

## Query families on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H (21) | 1.580416 | 0.552114 | 0.697298 | 0.739641 |
| Joins (24) | 0.949158 | 0.488573 | 0.541368 | 0.469454 |
| Grouping (24) | 0.897025 | 0.628147 | 0.714763 | 0.756354 |
| Top-K (9) | 0.410835 | 0.259313 | 0.410632 | 0.390498 |
| Lookups (9) | 0.327458 | 0.194148 | 0.226643 | 0.143170 |
| Wide scans (4) | 0.316125 | 0.245560 | 0.386887 | 0.254965 |
| Filters (10) | 0.169350 | 0.065741 | 0.089436 | 0.086885 |
| Distinct (5) | 0.086981 | 0.062900 | 0.094539 | 0.057761 |
| Sets (2) | 0.064370 | 0.040427 | 0.061786 | 0.039111 |
| Windows (1) | 0.017561 | 0.004359 | 0.005518 | 0.009512 |

## Original categories on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H query workload (21) | 1.580416 | 0.552114 | 0.697298 | 0.739641 |
| Distribution sensitivity (33) | 1.051279 | 0.697738 | 0.805437 | 0.632589 |
| Join scale & fanout (16) | 0.675015 | 0.349980 | 0.400698 | 0.338066 |
| Projection & width (12) | 0.547473 | 0.436603 | 0.714045 | 0.591200 |
| Constrained memory (8) | 0.393042 | 0.302932 | 0.346990 | 0.393777 |
| Event analytics mix (11) | 0.315668 | 0.102966 | 0.135910 | 0.143847 |
| Operational BI mix (8) | 0.256384 | 0.098949 | 0.128492 | 0.108228 |

## Supplied Linux run

| Sum of SQL-through-Arrow medians in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| Standard (80) | 23.812932 | 4.838432 | 5.287766 | 5.654170 |
| Constrained (8) | 3.318697 | 1.022512 | 1.080204 | 1.236675 |
| TPC-H (1) | 1.291782 | 0.037937 | 0.045815 | 0.059169 |
| All (89) | 28.423411 | 5.898881 | 6.413785 | 6.950014 |
