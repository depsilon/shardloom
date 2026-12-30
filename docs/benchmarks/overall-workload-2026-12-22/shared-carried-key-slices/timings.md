## ShardLoom by input on the same build

File preparation is separate. Only the full Parquet workflow determines retention.

| Clock in seconds, 111 calls | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014445 | 0.014782 | 0.014765 | 0.014535 |
| Context creation | 0.155393 | 0.157428 | 0.157613 | 0.156938 |
| Registration | 0.000882 | 0.000890 | 0.000890 | 0.000892 |
| Session setup | 0.170719 | 0.173100 | 0.173267 | 0.172365 |
| SQL declaration | 0.042505 | 0.044734 | 0.043437 | 0.043134 |
| Engine execution | 4.210307 | 6.914312 | 5.666141 | 3.611658 |
| Other work inside `collect()` | 0.082785 | 0.206262 | 0.074767 | 0.068587 |
| Public `collect()` | 4.293092 | 7.120574 | 5.740908 | 3.680245 |
| Arrow export | 0.273311 | 0.271389 | 0.269266 | 0.275345 |
| Execution through Arrow | 4.566403 | 7.391963 | 6.010174 | 3.955590 |
| **SQL through Arrow** | 4.608908 | 7.436696 | 6.053611 | 3.998724 |
| **With session setup** | 4.779627 | 7.609797 | 6.226878 | 4.171090 |

### Engine execution by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.077454 | 0.481223 | 0.322387 | 0.194857 |
| Filters | 10 | 0.128277 | 0.267415 | 0.160523 | 0.082476 |
| Grouping | 25 | 0.714977 | 1.147865 | 1.027873 | 0.676360 |
| Distinct | 5 | 0.057103 | 0.088197 | 0.061400 | 0.038311 |
| Top-K | 9 | 0.311778 | 0.573093 | 0.812609 | 0.296818 |
| Joins | 24 | 0.921039 | 1.588257 | 1.115277 | 0.818937 |
| Sets | 2 | 0.049154 | 0.056638 | 0.048142 | 0.029146 |
| Windows | 1 | 0.011861 | 0.042973 | 0.013598 | 0.013976 |
| Wide scans | 4 | 0.295935 | 0.000712 | 0.000423 | 0.130710 |
| TPC-H | 22 | 1.642728 | 2.667939 | 2.103910 | 1.330069 |

### SQL through Arrow by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.232262 | 0.655184 | 0.477365 | 0.352849 |
| Filters | 10 | 0.135810 | 0.282362 | 0.167375 | 0.089037 |
| Grouping | 25 | 0.787627 | 1.233844 | 1.094451 | 0.743373 |
| Distinct | 5 | 0.060477 | 0.095386 | 0.064497 | 0.041228 |
| Top-K | 9 | 0.319638 | 0.598226 | 0.819416 | 0.302713 |
| Joins | 24 | 0.939882 | 1.623910 | 1.132355 | 0.835239 |
| Sets | 2 | 0.050610 | 0.059649 | 0.049444 | 0.031017 |
| Windows | 1 | 0.012575 | 0.044448 | 0.014240 | 0.014619 |
| Wide scans | 4 | 0.348710 | 0.067754 | 0.052762 | 0.182069 |
| TPC-H | 22 | 1.721317 | 2.775932 | 2.181706 | 1.406581 |

## Matched answers on local inputs and saved competitors (109)

| Clock in seconds | ShardLoom Parquet | ShardLoom Direct Vortex | ShardLoom ORC | ShardLoom Arrow IPC | Polars Parquet | DuckDB Parquet | DataFusion Parquet |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Imports | 0.014445 | 0.014782 | 0.014765 | 0.014535 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.155393 | 0.157428 | 0.157613 | 0.156938 | 0.000368 | 0.052136 | 0.002136 |
| Registration | 0.000882 | 0.000890 | 0.000890 | 0.000892 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.170719 | 0.173100 | 0.173267 | 0.172365 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.037579 | 0.039927 | 0.038676 | 0.038188 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 4.007255 | 6.611255 | 5.393965 | 3.421121 | — | — | — |
| Other work inside `collect()` | 0.079740 | 0.200803 | 0.071844 | 0.065784 | — | — | — |
| Public `collect()` | 4.086994 | 6.812057 | 5.465809 | 3.486905 | 2.318495 | — | — |
| Arrow export | 0.226617 | 0.225774 | 0.222695 | 0.228070 | 0.214507 | — | — |
| Execution through Arrow | 4.313611 | 7.037832 | 5.688504 | 3.714974 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 4.351190 | 7.077759 | 5.727180 | 3.753162 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 4.521909 | 7.250859 | 5.900447 | 3.925527 | 2.863094 | 3.470457 | 3.330499 |

## Local Parquet timing on 109 common answers

| Clock in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014445 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.155393 | 0.000368 | 0.052136 | 0.002136 |
| Parquet registration | 0.000882 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.170719 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.037579 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 4.007255 | — | — | — |
| Other work inside `collect()` | 0.079740 | — | — | — |
| Public `collect()` | 4.086994 | 2.318495 | — | — |
| Arrow export | 0.226617 | 0.214507 | — | — |
| Execution through Arrow | 4.313611 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 4.351190 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 4.521909 | 2.863094 | 3.470457 | 3.330499 |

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
| Selective joins and late payloads | 11 | 1.029412 | 0.332927 | 0.696485 | 33.9% |
| Direct joins, outer joins and fanout | 22 | 0.743489 | 0.429731 | 0.313758 | 15.2% |
| Repeated inputs and subqueries | 9 | 0.458935 | 0.192092 | 0.266842 | 13.0% |
| Grouping and DISTINCT | 30 | 0.862597 | 0.638792 | 0.223806 | 10.9% |
| Lookups and filters | 19 | 0.368072 | 0.158682 | 0.209390 | 10.2% |
| Wide scans | 4 | 0.348710 | 0.204993 | 0.143716 | 7.0% |
| Decimal and conditional reductions | 2 | 0.157152 | 0.032820 | 0.124332 | 6.0% |
| Top-K | 9 | 0.319638 | 0.263112 | 0.056527 | 2.7% |
| Sets | 2 | 0.050610 | 0.036130 | 0.014480 | 0.7% |
| Windows | 1 | 0.012575 | 0.004359 | 0.008216 | 0.4% |
| **All common answers** | 109 | 4.351190 | 2.293637 | 2.057553 | 100.0% |

## ShardLoom query time by family

Each statement appears once. Engine time covers prepared query execution, including
input reads, decoding, operators, output construction, validation and certification.
A join in a TPC-H statement stays in TPC-H. The rows group whole queries.
Share uses the common cohort’s total engine time. The four time components
add to SQL through Arrow before rounding. Session setup is separate.

| Query family | Cases | Engine share | SQL declaration, s | Engine, s | Other collect, s | Arrow, s | SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| TPC-H | 21 | 36.74% | 0.003907 | 1.472452 | 0.018902 | 0.001806 | 1.497068 |
| Joins | 24 | 22.98% | 0.003274 | 0.921039 | 0.014046 | 0.001522 | 0.939882 |
| Grouping | 24 | 17.02% | 0.007551 | 0.682201 | 0.014333 | 0.050072 | 0.754158 |
| Top-K | 9 | 7.78% | 0.001076 | 0.311778 | 0.006041 | 0.000743 | 0.319638 |
| Wide scans | 4 | 7.38% | 0.004980 | 0.295935 | 0.005419 | 0.042375 | 0.348710 |
| Filters | 10 | 3.20% | 0.001487 | 0.128277 | 0.005424 | 0.000623 | 0.135810 |
| Lookups | 9 | 1.93% | 0.014317 | 0.077454 | 0.011475 | 0.129016 | 0.232262 |
| Distinct | 5 | 1.42% | 0.000589 | 0.057103 | 0.002483 | 0.000302 | 0.060477 |
| Sets | 2 | 1.23% | 0.000258 | 0.049154 | 0.001093 | 0.000105 | 0.050610 |
| Windows | 1 | 0.30% | 0.000140 | 0.011861 | 0.000522 | 0.000052 | 0.012575 |
| **All common answers** | 109 | 100.00% | 0.037579 | 4.007255 | 0.079740 | 0.226617 | 4.351190 |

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
| Standard (80) | 2.534064 | 1.686237 | 2.184582 | 1.813931 |
| TPC-H (21) | 1.497068 | 0.552114 | 0.697298 | 0.739641 |
| Constrained (8) | 0.320058 | 0.302932 | 0.346990 | 0.393777 |

## Query families on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H (21) | 1.497068 | 0.552114 | 0.697298 | 0.739641 |
| Joins (24) | 0.939882 | 0.488573 | 0.541368 | 0.469454 |
| Grouping (24) | 0.754158 | 0.628147 | 0.714763 | 0.756354 |
| Wide scans (4) | 0.348710 | 0.245560 | 0.386887 | 0.254965 |
| Top-K (9) | 0.319638 | 0.259313 | 0.410632 | 0.390498 |
| Lookups (9) | 0.232262 | 0.194148 | 0.226643 | 0.143170 |
| Filters (10) | 0.135810 | 0.065741 | 0.089436 | 0.086885 |
| Distinct (5) | 0.060477 | 0.062900 | 0.094539 | 0.057761 |
| Sets (2) | 0.050610 | 0.040427 | 0.061786 | 0.039111 |
| Windows (1) | 0.012575 | 0.004359 | 0.005518 | 0.009512 |

## Original categories on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H query workload (21) | 1.497068 | 0.552114 | 0.697298 | 0.739641 |
| Distribution sensitivity (33) | 0.836779 | 0.697738 | 0.805437 | 0.632589 |
| Join scale & fanout (16) | 0.714567 | 0.349980 | 0.400698 | 0.338066 |
| Projection & width (12) | 0.513569 | 0.436603 | 0.714045 | 0.591200 |
| Constrained memory (8) | 0.320058 | 0.302932 | 0.346990 | 0.393777 |
| Event analytics mix (11) | 0.255858 | 0.102966 | 0.135910 | 0.143847 |
| Operational BI mix (8) | 0.213292 | 0.098949 | 0.128492 | 0.108228 |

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
| SQL through Arrow | 4.589339 | 4.608908 | 0.019569 |
| Including session setup | 4.757814 | 4.779627 | 0.021814 |

**Drop** on the SQL-through-Arrow total.
