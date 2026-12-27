## ShardLoom by input on the same build

File preparation is separate. Only the full Parquet workflow determines retention.

| Clock in seconds, 111 calls | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014633 | 0.014494 | 0.014674 | 0.014744 |
| Context creation | 0.156518 | 0.156152 | 0.156756 | 0.157077 |
| Registration | 0.000888 | 0.000883 | 0.000894 | 0.000912 |
| Session setup | 0.172039 | 0.171529 | 0.172324 | 0.172733 |
| SQL declaration | 0.042074 | 0.043933 | 0.042574 | 0.042659 |
| Engine execution | 5.953661 | 10.694098 | 8.882573 | 5.770875 |
| Other work inside `collect()` | 0.077462 | 0.194715 | 0.068288 | 0.063482 |
| Public `collect()` | 6.031123 | 10.888813 | 8.950861 | 5.834357 |
| Arrow export | 0.278217 | 0.273448 | 0.269391 | 0.276169 |
| Execution through Arrow | 6.309340 | 11.162261 | 9.220252 | 6.110526 |
| **SQL through Arrow** | 6.351414 | 11.206195 | 9.262826 | 6.153185 |
| **With session setup** | 6.523453 | 11.377724 | 9.435150 | 6.325918 |

### Engine execution by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.077016 | 0.445252 | 0.320318 | 0.217299 |
| Filters | 10 | 0.133158 | 0.245805 | 0.180783 | 0.086843 |
| Grouping | 25 | 0.901058 | 1.667364 | 1.475389 | 0.930769 |
| Distinct | 5 | 0.166167 | 0.182234 | 0.203123 | 0.154221 |
| Top-K | 9 | 0.347501 | 1.197167 | 1.119777 | 0.633067 |
| Joins | 24 | 1.309157 | 3.178423 | 1.812110 | 1.258411 |
| Sets | 2 | 0.050424 | 0.073716 | 0.054777 | 0.030206 |
| Windows | 1 | 0.012223 | 0.068019 | 0.013854 | 0.014628 |
| Wide scans | 4 | 0.588350 | 0.000725 | 0.766116 | 0.436255 |
| TPC-H | 22 | 2.368608 | 3.635393 | 2.936326 | 2.009176 |

### SQL through Arrow by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.232047 | 0.616291 | 0.469273 | 0.372311 |
| Filters | 10 | 0.140583 | 0.260723 | 0.187468 | 0.093245 |
| Grouping | 25 | 0.969942 | 1.750099 | 1.539303 | 0.994221 |
| Distinct | 5 | 0.169639 | 0.189424 | 0.206217 | 0.157288 |
| Top-K | 9 | 0.355420 | 1.220891 | 1.126502 | 0.639087 |
| Joins | 24 | 1.327967 | 3.214368 | 1.829340 | 1.274942 |
| Sets | 2 | 0.051934 | 0.076546 | 0.056121 | 0.032056 |
| Windows | 1 | 0.012943 | 0.069426 | 0.014500 | 0.015261 |
| Wide scans | 4 | 0.643456 | 0.065020 | 0.820344 | 0.489134 |
| TPC-H | 22 | 2.447483 | 3.743407 | 3.013758 | 2.085641 |

## Matched answers on local inputs and saved competitors (109)

| Clock in seconds | ShardLoom Parquet | ShardLoom Direct Vortex | ShardLoom ORC | ShardLoom Arrow IPC | Polars Parquet | DuckDB Parquet | DataFusion Parquet |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Imports | 0.014633 | 0.014494 | 0.014674 | 0.014744 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.156518 | 0.156152 | 0.156756 | 0.157077 | 0.000368 | 0.052136 | 0.002136 |
| Registration | 0.000888 | 0.000883 | 0.000894 | 0.000912 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.172039 | 0.171529 | 0.172324 | 0.172733 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.037212 | 0.039188 | 0.037868 | 0.037693 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 5.556875 | 10.174607 | 8.395693 | 5.366389 | — | — | — |
| Other work inside `collect()` | 0.075371 | 0.190319 | 0.066377 | 0.061622 | — | — | — |
| Public `collect()` | 5.632245 | 10.364926 | 8.462070 | 5.428011 | 2.318495 | — | — |
| Arrow export | 0.230384 | 0.226004 | 0.221990 | 0.227893 | 0.214507 | — | — |
| Execution through Arrow | 5.862630 | 10.590930 | 8.684061 | 5.655904 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 5.899842 | 10.630117 | 8.721929 | 5.693597 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 6.071881 | 10.801646 | 8.894253 | 5.866330 | 2.863094 | 3.470457 | 3.330499 |

## Local Parquet timing on 109 common answers

| Clock in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014633 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.156518 | 0.000368 | 0.052136 | 0.002136 |
| Parquet registration | 0.000888 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.172039 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.037212 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 5.556875 | — | — | — |
| Other work inside `collect()` | 0.075371 | — | — | — |
| Public `collect()` | 5.632245 | 2.318495 | — | — |
| Arrow export | 0.230384 | 0.214507 | — | — |
| Execution through Arrow | 5.862630 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 5.899842 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 6.071881 | 2.863094 | 3.470457 | 3.330499 |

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
| Selective joins and late payloads | 11 | 1.392622 | 0.332927 | 1.059696 | 29.4% |
| Direct joins, outer joins and fanout | 22 | 0.991891 | 0.429731 | 0.562160 | 15.6% |
| Grouping and DISTINCT | 30 | 1.182390 | 0.638792 | 0.543599 | 15.1% |
| Repeated inputs and subqueries | 9 | 0.684726 | 0.192092 | 0.492634 | 13.7% |
| Wide scans | 4 | 0.643456 | 0.204993 | 0.438463 | 12.2% |
| Lookups and filters | 19 | 0.372630 | 0.158682 | 0.213948 | 5.9% |
| Decimal and conditional reductions | 2 | 0.211829 | 0.032820 | 0.179010 | 5.0% |
| Top-K | 9 | 0.355420 | 0.263112 | 0.092309 | 2.6% |
| Sets | 2 | 0.051934 | 0.036130 | 0.015804 | 0.4% |
| Windows | 1 | 0.012943 | 0.004359 | 0.008584 | 0.2% |
| **All common answers** | 109 | 5.899842 | 2.293637 | 3.606205 | 100.0% |

## ShardLoom query time by family

Each statement appears once. Engine time covers prepared query execution, including
input reads, decoding, operators, output construction, validation and certification.
A join in a TPC-H statement stays in TPC-H. The rows group whole queries.
Share uses the common cohort’s total engine time. The four time components
add to SQL through Arrow before rounding. Session setup is separate.

| Query family | Cases | Engine share | SQL declaration, s | Engine, s | Other collect, s | Arrow, s | SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| TPC-H | 21 | 36.07% | 0.003960 | 2.004521 | 0.019047 | 0.001816 | 2.029344 |
| Joins | 24 | 23.56% | 0.003274 | 1.309157 | 0.014037 | 0.001499 | 1.327967 |
| Grouping | 24 | 15.63% | 0.007485 | 0.868359 | 0.013442 | 0.047223 | 0.936509 |
| Wide scans | 4 | 10.59% | 0.004962 | 0.588350 | 0.004490 | 0.045654 | 0.643456 |
| Top-K | 9 | 6.25% | 0.001105 | 0.347501 | 0.006074 | 0.000740 | 0.355420 |
| Distinct | 5 | 2.99% | 0.000600 | 0.166167 | 0.002554 | 0.000317 | 0.169639 |
| Filters | 10 | 2.40% | 0.001475 | 0.133158 | 0.005349 | 0.000602 | 0.140583 |
| Lookups | 9 | 1.39% | 0.013954 | 0.077016 | 0.008723 | 0.132354 | 0.232047 |
| Sets | 2 | 0.91% | 0.000264 | 0.050424 | 0.001123 | 0.000123 | 0.051934 |
| Windows | 1 | 0.22% | 0.000134 | 0.012223 | 0.000532 | 0.000054 | 0.012943 |
| **All common answers** | 109 | 100.00% | 0.037212 | 5.556875 | 0.075371 | 0.230384 | 5.899842 |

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
| Standard (80) | 3.479039 | 1.686237 | 2.184582 | 1.813931 |
| TPC-H (21) | 2.029344 | 0.552114 | 0.697298 | 0.739641 |
| Constrained (8) | 0.391459 | 0.302932 | 0.346990 | 0.393777 |

## Query families on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H (21) | 2.029344 | 0.552114 | 0.697298 | 0.739641 |
| Joins (24) | 1.327967 | 0.488573 | 0.541368 | 0.469454 |
| Grouping (24) | 0.936509 | 0.628147 | 0.714763 | 0.756354 |
| Wide scans (4) | 0.643456 | 0.245560 | 0.386887 | 0.254965 |
| Top-K (9) | 0.355420 | 0.259313 | 0.410632 | 0.390498 |
| Lookups (9) | 0.232047 | 0.194148 | 0.226643 | 0.143170 |
| Distinct (5) | 0.169639 | 0.062900 | 0.094539 | 0.057761 |
| Filters (10) | 0.140583 | 0.065741 | 0.089436 | 0.086885 |
| Sets (2) | 0.051934 | 0.040427 | 0.061786 | 0.039111 |
| Windows (1) | 0.012943 | 0.004359 | 0.005518 | 0.009512 |

## Original categories on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H query workload (21) | 2.029344 | 0.552114 | 0.697298 | 0.739641 |
| Join scale & fanout (16) | 1.076857 | 0.349980 | 0.400698 | 0.338066 |
| Distribution sensitivity (33) | 1.053638 | 0.697738 | 0.805437 | 0.632589 |
| Projection & width (12) | 0.818278 | 0.436603 | 0.714045 | 0.591200 |
| Constrained memory (8) | 0.391459 | 0.302932 | 0.346990 | 0.393777 |
| Event analytics mix (11) | 0.290844 | 0.102966 | 0.135910 | 0.143847 |
| Operational BI mix (8) | 0.239421 | 0.098949 | 0.128492 | 0.108228 |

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
| SQL through Arrow | 6.390502 | 6.351414 | -0.039088 |
| Including session setup | 6.564877 | 6.523453 | -0.041423 |

**Retain** on the SQL-through-Arrow total.
