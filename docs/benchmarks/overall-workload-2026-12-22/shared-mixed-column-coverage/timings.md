## ShardLoom by input on the same build

File preparation is separate. Only the full Parquet workflow determines retention.

| Clock in seconds, 111 calls | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.017623 | 0.017662 | 0.017656 | 0.017571 |
| Context creation | 0.186339 | 0.186508 | 0.185333 | 0.186773 |
| Registration | 0.000907 | 0.000904 | 0.000903 | 0.000919 |
| Session setup | 0.204869 | 0.205074 | 0.203892 | 0.205262 |
| SQL declaration | 0.047522 | 0.049728 | 0.047024 | 0.047792 |
| Engine execution | 4.493514 | 7.413739 | 5.687916 | 7.065641 |
| Other work inside `collect()` | 0.298390 | 0.281144 | 0.260259 | 0.236054 |
| Public `collect()` | 4.791904 | 7.694883 | 5.948175 | 7.301695 |
| Arrow export | 0.349478 | 0.345344 | 0.346126 | 0.348242 |
| Execution through Arrow | 5.141382 | 8.040226 | 6.294301 | 7.649937 |
| **SQL through Arrow** | 5.188904 | 8.089954 | 6.341325 | 7.697728 |
| **With session setup** | 5.393773 | 8.295028 | 6.545217 | 7.902990 |

### Engine execution by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.109107 | 0.554410 | 0.344545 | 0.961884 |
| Filters | 10 | 0.150242 | 0.289902 | 0.175550 | 0.245179 |
| Grouping | 25 | 0.797182 | 1.236834 | 1.071922 | 1.170910 |
| Distinct | 5 | 0.066181 | 0.088500 | 0.065681 | 0.096067 |
| Top-K | 9 | 0.368529 | 0.606000 | 0.871307 | 0.858025 |
| Joins | 24 | 0.858734 | 1.575264 | 0.975859 | 1.129389 |
| Sets | 2 | 0.057609 | 0.057765 | 0.053737 | 0.055852 |
| Windows | 1 | 0.012705 | 0.042556 | 0.014213 | 0.048350 |
| Wide scans | 4 | 0.342481 | 0.000715 | 0.000426 | 0.450081 |
| TPC-H | 22 | 1.730744 | 2.961794 | 2.114676 | 2.049904 |

### SQL through Arrow by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.320656 | 0.767563 | 0.548245 | 1.161887 |
| Filters | 10 | 0.173340 | 0.304893 | 0.189258 | 0.261874 |
| Grouping | 25 | 0.926420 | 1.337355 | 1.180031 | 1.276347 |
| Distinct | 5 | 0.081652 | 0.095901 | 0.080710 | 0.107507 |
| Top-K | 9 | 0.389922 | 0.631219 | 0.888916 | 0.870896 |
| Joins | 24 | 0.928586 | 1.648304 | 1.045762 | 1.184729 |
| Sets | 2 | 0.059990 | 0.060753 | 0.057469 | 0.073679 |
| Windows | 1 | 0.016797 | 0.044059 | 0.018832 | 0.052197 |
| Wide scans | 4 | 0.417932 | 0.081646 | 0.073312 | 0.519278 |
| TPC-H | 22 | 1.873610 | 3.118261 | 2.258790 | 2.189333 |

## Matched answers on local inputs and saved competitors (109)

| Clock in seconds | ShardLoom Parquet | ShardLoom Direct Vortex | ShardLoom ORC | ShardLoom Arrow IPC | Polars Parquet | DuckDB Parquet | DataFusion Parquet |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Imports | 0.017623 | 0.017662 | 0.017656 | 0.017571 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.186339 | 0.186508 | 0.185333 | 0.186773 | 0.000368 | 0.052136 | 0.002136 |
| Registration | 0.000907 | 0.000904 | 0.000903 | 0.000919 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.204869 | 0.205074 | 0.203892 | 0.205262 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.042087 | 0.044264 | 0.041656 | 0.042154 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 4.277876 | 7.066635 | 5.404901 | 6.779008 | — | — | — |
| Other work inside `collect()` | 0.290745 | 0.274947 | 0.252881 | 0.232531 | — | — | — |
| Public `collect()` | 4.568621 | 7.341582 | 5.657782 | 7.011539 | 2.318495 | — | — |
| Arrow export | 0.288547 | 0.286449 | 0.284502 | 0.286832 | 0.214507 | — | — |
| Execution through Arrow | 4.857168 | 7.628031 | 5.942284 | 7.298371 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 4.899255 | 7.672295 | 5.983939 | 7.340524 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 5.104125 | 7.877368 | 6.187831 | 7.545786 | 2.863094 | 3.470457 | 3.330499 |

## Local Parquet timing on 109 common answers

| Clock in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.017623 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.186339 | 0.000368 | 0.052136 | 0.002136 |
| Parquet registration | 0.000907 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.204869 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.042087 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 4.277876 | — | — | — |
| Other work inside `collect()` | 0.290745 | — | — | — |
| Public `collect()` | 4.568621 | 2.318495 | — | — |
| Arrow export | 0.288547 | 0.214507 | — | — |
| Execution through Arrow | 4.857168 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 4.899255 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 5.104125 | 2.863094 | 3.470457 | 3.330499 |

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
| Selective joins and late payloads | 11 | 0.986718 | 0.332927 | 0.653792 | 25.1% |
| Direct joins, outer joins and fanout | 22 | 0.849807 | 0.429731 | 0.420076 | 16.1% |
| Grouping and DISTINCT | 30 | 1.016471 | 0.638792 | 0.377679 | 14.5% |
| Repeated inputs and subqueries | 9 | 0.530416 | 0.192092 | 0.338324 | 13.0% |
| Lookups and filters | 19 | 0.493995 | 0.158682 | 0.335313 | 12.9% |
| Wide scans | 4 | 0.417932 | 0.204993 | 0.212939 | 8.2% |
| Top-K | 9 | 0.389922 | 0.263112 | 0.126810 | 4.9% |
| Decimal and conditional reductions | 2 | 0.137207 | 0.032820 | 0.104387 | 4.0% |
| Sets | 2 | 0.059990 | 0.036130 | 0.023860 | 0.9% |
| Windows | 1 | 0.016797 | 0.004359 | 0.012438 | 0.5% |
| **All common answers** | 109 | 4.899255 | 2.293637 | 2.605618 | 100.0% |

## ShardLoom query time by family

Each statement appears once. Engine time covers prepared query execution, including
input reads, decoding, operators, output construction, validation and certification.
A join in a TPC-H statement stays in TPC-H. The rows group whole queries.
Share uses the common cohort’s total engine time. The four time components
add to SQL through Arrow before rounding. Session setup is separate.

| Query family | Cases | Engine share | SQL declaration, s | Engine, s | Other collect, s | Arrow, s | SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| TPC-H | 21 | 36.27% | 0.004103 | 1.551635 | 0.067778 | 0.001877 | 1.625392 |
| Joins | 24 | 20.07% | 0.003407 | 0.858734 | 0.064853 | 0.001592 | 0.928586 |
| Grouping | 24 | 17.78% | 0.008460 | 0.760654 | 0.055570 | 0.060305 | 0.884988 |
| Top-K | 9 | 8.61% | 0.001159 | 0.368529 | 0.019467 | 0.000767 | 0.389922 |
| Wide scans | 4 | 8.01% | 0.005710 | 0.342481 | 0.013699 | 0.056043 | 0.417932 |
| Filters | 10 | 3.51% | 0.001499 | 0.150242 | 0.020959 | 0.000639 | 0.173340 |
| Lookups | 9 | 2.55% | 0.016670 | 0.109107 | 0.028058 | 0.166821 | 0.320656 |
| Distinct | 5 | 1.55% | 0.000626 | 0.066181 | 0.014530 | 0.000315 | 0.081652 |
| Sets | 2 | 1.35% | 0.000294 | 0.057609 | 0.001961 | 0.000126 | 0.059990 |
| Windows | 1 | 0.30% | 0.000160 | 0.012705 | 0.003870 | 0.000061 | 0.016797 |
| **All common answers** | 109 | 100.00% | 0.042087 | 4.277876 | 0.290745 | 0.288547 | 4.899255 |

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
| Standard (80) | 2.896669 | 1.686237 | 2.184582 | 1.813931 |
| TPC-H (21) | 1.625392 | 0.552114 | 0.697298 | 0.739641 |
| Constrained (8) | 0.377194 | 0.302932 | 0.346990 | 0.393777 |

## Query families on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H (21) | 1.625392 | 0.552114 | 0.697298 | 0.739641 |
| Joins (24) | 0.928586 | 0.488573 | 0.541368 | 0.469454 |
| Grouping (24) | 0.884988 | 0.628147 | 0.714763 | 0.756354 |
| Wide scans (4) | 0.417932 | 0.245560 | 0.386887 | 0.254965 |
| Top-K (9) | 0.389922 | 0.259313 | 0.410632 | 0.390498 |
| Lookups (9) | 0.320656 | 0.194148 | 0.226643 | 0.143170 |
| Filters (10) | 0.173340 | 0.065741 | 0.089436 | 0.086885 |
| Distinct (5) | 0.081652 | 0.062900 | 0.094539 | 0.057761 |
| Sets (2) | 0.059990 | 0.040427 | 0.061786 | 0.039111 |
| Windows (1) | 0.016797 | 0.004359 | 0.005518 | 0.009512 |

## Original categories on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H query workload (21) | 1.625392 | 0.552114 | 0.697298 | 0.739641 |
| Distribution sensitivity (33) | 1.033234 | 0.697738 | 0.805437 | 0.632589 |
| Join scale & fanout (16) | 0.652388 | 0.349980 | 0.400698 | 0.338066 |
| Projection & width (12) | 0.641971 | 0.436603 | 0.714045 | 0.591200 |
| Constrained memory (8) | 0.377194 | 0.302932 | 0.346990 | 0.393777 |
| Event analytics mix (11) | 0.313319 | 0.102966 | 0.135910 | 0.143847 |
| Operational BI mix (8) | 0.255756 | 0.098949 | 0.128492 | 0.108228 |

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
| SQL through Arrow | 4.341663 | 5.188904 | 0.847241 |
| Including session setup | 4.511398 | 5.393773 | 0.882375 |

**Drop** on the SQL-through-Arrow total.
