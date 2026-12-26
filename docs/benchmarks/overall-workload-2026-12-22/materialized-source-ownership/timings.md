## ShardLoom by input on the same build

File preparation is separate. Only the full Parquet workflow determines retention.

| Clock in seconds, 111 calls | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014833 | 0.014838 | 0.014837 | 0.014858 |
| Context creation | 0.158817 | 0.158590 | 0.160061 | 0.160282 |
| Registration | 0.000921 | 0.000907 | 0.000945 | 0.000934 |
| Session setup | 0.174571 | 0.174335 | 0.175843 | 0.176074 |
| SQL declaration | 0.043223 | 0.044965 | 0.042879 | 0.043203 |
| Engine execution | 7.939361 | 13.488378 | 12.276722 | 7.465346 |
| Other work inside `collect()` | 0.077735 | 0.193568 | 0.068415 | 0.063110 |
| Public `collect()` | 8.017096 | 13.681946 | 12.345137 | 7.528456 |
| Arrow export | 0.276880 | 0.268953 | 0.281024 | 0.275146 |
| Execution through Arrow | 8.293976 | 13.950899 | 12.626161 | 7.803602 |
| **SQL through Arrow** | 8.337198 | 13.995864 | 12.669040 | 7.846805 |
| **With session setup** | 8.511770 | 14.170199 | 12.844883 | 8.022879 |

### Engine execution by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.097877 | 0.555248 | 0.659818 | 0.266732 |
| Filters | 10 | 0.133115 | 0.245058 | 0.186269 | 0.087934 |
| Grouping | 25 | 1.174467 | 1.964967 | 1.650671 | 1.149529 |
| Distinct | 5 | 0.168930 | 0.183544 | 0.210184 | 0.157370 |
| Top-K | 9 | 0.558583 | 1.392655 | 1.793839 | 0.796040 |
| Joins | 24 | 1.332270 | 3.333523 | 1.864001 | 1.270673 |
| Sets | 2 | 0.147313 | 0.154658 | 0.137685 | 0.091783 |
| Windows | 1 | 0.041162 | 0.093789 | 0.040001 | 0.044423 |
| Wide scans | 4 | 0.599905 | 0.001041 | 0.777059 | 0.442141 |
| TPC-H | 22 | 3.685739 | 5.563896 | 4.957195 | 3.158721 |

### SQL through Arrow by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.248532 | 0.720693 | 0.814948 | 0.420190 |
| Filters | 10 | 0.140623 | 0.259910 | 0.192976 | 0.094346 |
| Grouping | 25 | 1.242192 | 2.047108 | 1.715763 | 1.213005 |
| Distinct | 5 | 0.172463 | 0.190903 | 0.213385 | 0.160483 |
| Top-K | 9 | 0.566534 | 1.416263 | 1.800598 | 0.802040 |
| Joins | 24 | 1.351325 | 3.369146 | 1.881084 | 1.287648 |
| Sets | 2 | 0.148770 | 0.157498 | 0.139042 | 0.093033 |
| Windows | 1 | 0.041910 | 0.095183 | 0.040676 | 0.045095 |
| Wide scans | 4 | 0.658495 | 0.065439 | 0.832497 | 0.495657 |
| TPC-H | 22 | 3.766354 | 5.673719 | 5.038070 | 3.235307 |

## Matched answers on local inputs and saved competitors (109)

| Clock in seconds | ShardLoom Parquet | ShardLoom Direct Vortex | ShardLoom ORC | ShardLoom Arrow IPC | Polars Parquet | DuckDB Parquet | DataFusion Parquet |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Imports | 0.014833 | 0.014838 | 0.014837 | 0.014858 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.158817 | 0.158590 | 0.160061 | 0.160282 | 0.000368 | 0.052136 | 0.002136 |
| Registration | 0.000921 | 0.000907 | 0.000945 | 0.000934 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.174571 | 0.174335 | 0.175843 | 0.176074 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.038026 | 0.039856 | 0.038207 | 0.038085 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 7.533855 | 12.949171 | 11.776581 | 7.061107 | — | — | — |
| Other work inside `collect()` | 0.075575 | 0.189112 | 0.066504 | 0.061199 | — | — | — |
| Public `collect()` | 7.609430 | 13.138284 | 11.843085 | 7.122307 | 2.318495 | — | — |
| Arrow export | 0.227401 | 0.220196 | 0.230106 | 0.226966 | 0.214507 | — | — |
| Execution through Arrow | 7.836831 | 13.358479 | 12.073191 | 7.349273 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 7.874858 | 13.398335 | 12.111398 | 7.387358 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 8.049429 | 13.572671 | 12.287241 | 7.563432 | 2.863094 | 3.470457 | 3.330499 |

## Local Parquet timing on 109 common answers

| Clock in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014833 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.158817 | 0.000368 | 0.052136 | 0.002136 |
| Parquet registration | 0.000921 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.174571 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.038026 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 7.533855 | — | — | — |
| Other work inside `collect()` | 0.075575 | — | — | — |
| Public `collect()` | 7.609430 | 2.318495 | — | — |
| Arrow export | 0.227401 | 0.214507 | — | — |
| Execution through Arrow | 7.836831 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 7.874858 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 8.049429 | 2.863094 | 3.470457 | 3.330499 |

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
| Selective joins and late payloads | 11 | 2.219276 | 0.332927 | 1.886349 | 33.8% |
| Repeated inputs and subqueries | 9 | 1.025988 | 0.192092 | 0.833896 | 14.9% |
| Grouping and DISTINCT | 30 | 1.464242 | 0.638792 | 0.825450 | 14.8% |
| Direct joins, outer joins and fanout | 22 | 1.059479 | 0.429731 | 0.629748 | 11.3% |
| Wide scans | 4 | 0.658495 | 0.204993 | 0.453502 | 8.1% |
| Top-K | 9 | 0.566534 | 0.263112 | 0.303423 | 5.4% |
| Decimal and conditional reductions | 2 | 0.301009 | 0.032820 | 0.268189 | 4.8% |
| Lookups and filters | 19 | 0.389156 | 0.158682 | 0.230474 | 4.1% |
| Sets | 2 | 0.148770 | 0.036130 | 0.112639 | 2.0% |
| Windows | 1 | 0.041910 | 0.004359 | 0.037551 | 0.7% |
| **All common answers** | 109 | 7.874858 | 2.293637 | 5.581221 | 100.0% |

## ShardLoom query time by family

Each statement appears once. Engine time covers prepared query execution, including
input reads, decoding, operators, output construction, validation and certification.
A join in a TPC-H statement stays in TPC-H. The rows group whole queries.
Share uses the common cohort’s total engine time. The four time components
add to SQL through Arrow before rounding. Session setup is separate.

| Query family | Cases | Engine share | SQL declaration, s | Engine, s | Other collect, s | Arrow, s | SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| TPC-H | 21 | 43.98% | 0.003885 | 3.313264 | 0.018890 | 0.001746 | 3.337785 |
| Joins | 24 | 17.68% | 0.003300 | 1.332270 | 0.014254 | 0.001501 | 1.351325 |
| Grouping | 24 | 15.15% | 0.007671 | 1.141437 | 0.013718 | 0.045595 | 1.208421 |
| Wide scans | 4 | 7.96% | 0.005007 | 0.599905 | 0.004417 | 0.049165 | 0.658495 |
| Top-K | 9 | 7.41% | 0.001125 | 0.558583 | 0.006070 | 0.000756 | 0.566534 |
| Distinct | 5 | 2.24% | 0.000634 | 0.168930 | 0.002584 | 0.000316 | 0.172463 |
| Sets | 2 | 1.96% | 0.000278 | 0.147313 | 0.001064 | 0.000115 | 0.148770 |
| Filters | 10 | 1.77% | 0.001506 | 0.133115 | 0.005400 | 0.000603 | 0.140623 |
| Lookups | 9 | 1.30% | 0.014477 | 0.097877 | 0.008629 | 0.127549 | 0.248532 |
| Windows | 1 | 0.55% | 0.000144 | 0.041162 | 0.000549 | 0.000056 | 0.041910 |
| **All common answers** | 109 | 100.00% | 0.038026 | 7.533855 | 0.075575 | 0.227401 | 7.874858 |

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
| Standard (80) | 4.047760 | 1.686237 | 2.184582 | 1.813931 |
| TPC-H (21) | 3.337785 | 0.552114 | 0.697298 | 0.739641 |
| Constrained (8) | 0.489313 | 0.302932 | 0.346990 | 0.393777 |

## Query families on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H (21) | 3.337785 | 0.552114 | 0.697298 | 0.739641 |
| Joins (24) | 1.351325 | 0.488573 | 0.541368 | 0.469454 |
| Grouping (24) | 1.208421 | 0.628147 | 0.714763 | 0.756354 |
| Wide scans (4) | 0.658495 | 0.245560 | 0.386887 | 0.254965 |
| Top-K (9) | 0.566534 | 0.259313 | 0.410632 | 0.390498 |
| Lookups (9) | 0.248532 | 0.194148 | 0.226643 | 0.143170 |
| Distinct (5) | 0.172463 | 0.062900 | 0.094539 | 0.057761 |
| Sets (2) | 0.148770 | 0.040427 | 0.061786 | 0.039111 |
| Filters (10) | 0.140623 | 0.065741 | 0.089436 | 0.086885 |
| Windows (1) | 0.041910 | 0.004359 | 0.005518 | 0.009512 |

## Original categories on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H query workload (21) | 3.337785 | 0.552114 | 0.697298 | 0.739641 |
| Distribution sensitivity (33) | 1.306887 | 0.697738 | 0.805437 | 0.632589 |
| Join scale & fanout (16) | 1.096131 | 0.349980 | 0.400698 | 0.338066 |
| Projection & width (12) | 0.964787 | 0.436603 | 0.714045 | 0.591200 |
| Constrained memory (8) | 0.489313 | 0.302932 | 0.346990 | 0.393777 |
| Event analytics mix (11) | 0.356113 | 0.102966 | 0.135910 | 0.143847 |
| Operational BI mix (8) | 0.323842 | 0.098949 | 0.128492 | 0.108228 |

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
| SQL through Arrow | 8.513543 | 8.337198 | -0.176345 |
| Including session setup | 8.686547 | 8.511770 | -0.174777 |

**Retain** on the SQL-through-Arrow total.
