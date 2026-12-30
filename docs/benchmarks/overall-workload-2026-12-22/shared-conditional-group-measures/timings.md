## ShardLoom by input on the same build

File preparation is separate. Only the full Parquet workflow determines retention.

| Clock in seconds, 111 calls | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014665 | 0.014507 | 0.014676 | 0.014570 |
| Context creation | 0.156453 | 0.156974 | 0.156630 | 0.156403 |
| Registration | 0.000897 | 0.000891 | 0.000894 | 0.000902 |
| Session setup | 0.172014 | 0.172371 | 0.172201 | 0.171876 |
| SQL declaration | 0.042905 | 0.044869 | 0.043327 | 0.042843 |
| Engine execution | 3.974862 | 6.708956 | 5.359674 | 3.411914 |
| Other work inside `collect()` | 0.084724 | 0.205492 | 0.075443 | 0.069716 |
| Public `collect()` | 4.059586 | 6.914448 | 5.435117 | 3.481630 |
| Arrow export | 0.271142 | 0.274170 | 0.274633 | 0.289451 |
| Execution through Arrow | 4.330728 | 7.188618 | 5.709751 | 3.771080 |
| **SQL through Arrow** | 4.373634 | 7.233487 | 5.753077 | 3.813923 |
| **With session setup** | 4.545648 | 7.405858 | 5.925278 | 3.985799 |

### Engine execution by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.079608 | 0.482494 | 0.323798 | 0.217788 |
| Filters | 10 | 0.130818 | 0.261826 | 0.158811 | 0.081102 |
| Grouping | 25 | 0.700741 | 1.076620 | 0.989583 | 0.644306 |
| Distinct | 5 | 0.059256 | 0.088898 | 0.061334 | 0.038433 |
| Top-K | 9 | 0.318617 | 0.569524 | 0.808931 | 0.308120 |
| Joins | 24 | 0.791591 | 1.504372 | 0.949479 | 0.711137 |
| Sets | 2 | 0.051005 | 0.056755 | 0.048261 | 0.028177 |
| Windows | 1 | 0.011852 | 0.043731 | 0.013643 | 0.013889 |
| Wide scans | 4 | 0.301730 | 0.000723 | 0.000445 | 0.140665 |
| TPC-H | 22 | 1.529644 | 2.624014 | 2.005389 | 1.228295 |

### SQL through Arrow by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.235823 | 0.656466 | 0.482436 | 0.386278 |
| Filters | 10 | 0.138460 | 0.276726 | 0.165661 | 0.087682 |
| Grouping | 25 | 0.770431 | 1.162272 | 1.057528 | 0.712500 |
| Distinct | 5 | 0.062747 | 0.095894 | 0.064427 | 0.041376 |
| Top-K | 9 | 0.326640 | 0.594464 | 0.815685 | 0.314149 |
| Joins | 24 | 0.810741 | 1.540400 | 0.967146 | 0.727748 |
| Sets | 2 | 0.052545 | 0.059725 | 0.049634 | 0.030013 |
| Windows | 1 | 0.012588 | 0.045223 | 0.014299 | 0.014569 |
| Wide scans | 4 | 0.354773 | 0.070430 | 0.052067 | 0.195084 |
| TPC-H | 22 | 1.608886 | 2.731886 | 2.084194 | 1.304524 |

## Matched answers on local inputs and saved competitors (109)

| Clock in seconds | ShardLoom Parquet | ShardLoom Direct Vortex | ShardLoom ORC | ShardLoom Arrow IPC | Polars Parquet | DuckDB Parquet | DataFusion Parquet |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Imports | 0.014665 | 0.014507 | 0.014676 | 0.014570 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.156453 | 0.156974 | 0.156630 | 0.156403 | 0.000368 | 0.052136 | 0.002136 |
| Registration | 0.000897 | 0.000891 | 0.000894 | 0.000902 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.172014 | 0.172371 | 0.172201 | 0.171876 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.038122 | 0.040052 | 0.038331 | 0.038050 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 3.767448 | 6.408256 | 5.083413 | 3.219388 | — | — | — |
| Other work inside `collect()` | 0.081583 | 0.200025 | 0.072507 | 0.066886 | — | — | — |
| Public `collect()` | 3.849030 | 6.608281 | 5.155920 | 3.286274 | 2.318495 | — | — |
| Arrow export | 0.224175 | 0.227920 | 0.227391 | 0.242433 | 0.214507 | — | — |
| Execution through Arrow | 4.073206 | 6.836201 | 5.383311 | 3.528707 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 4.111328 | 6.876252 | 5.421641 | 3.566757 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 4.283342 | 7.048623 | 5.593842 | 3.738632 | 2.863094 | 3.470457 | 3.330499 |

## Local Parquet timing on 109 common answers

| Clock in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014665 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.156453 | 0.000368 | 0.052136 | 0.002136 |
| Parquet registration | 0.000897 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.172014 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.038122 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 3.767448 | — | — | — |
| Other work inside `collect()` | 0.081583 | — | — | — |
| Public `collect()` | 3.849030 | 2.318495 | — | — |
| Arrow export | 0.224175 | 0.214507 | — | — |
| Execution through Arrow | 4.073206 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 4.111328 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 4.283342 | 2.863094 | 3.470457 | 3.330499 |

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
| Selective joins and late payloads | 11 | 0.822784 | 0.332927 | 0.489858 | 26.9% |
| Direct joins, outer joins and fanout | 22 | 0.737875 | 0.429731 | 0.308145 | 17.0% |
| Repeated inputs and subqueries | 9 | 0.458724 | 0.192092 | 0.266632 | 14.7% |
| Lookups and filters | 19 | 0.374283 | 0.158682 | 0.215601 | 11.9% |
| Grouping and DISTINCT | 30 | 0.846050 | 0.638792 | 0.207258 | 11.4% |
| Wide scans | 4 | 0.354773 | 0.204993 | 0.149780 | 8.2% |
| Decimal and conditional reductions | 2 | 0.125065 | 0.032820 | 0.092246 | 5.1% |
| Top-K | 9 | 0.326640 | 0.263112 | 0.063529 | 3.5% |
| Sets | 2 | 0.052545 | 0.036130 | 0.016414 | 0.9% |
| Windows | 1 | 0.012588 | 0.004359 | 0.008229 | 0.5% |
| **All common answers** | 109 | 4.111328 | 2.293637 | 1.817690 | 100.0% |

## ShardLoom query time by family

Each statement appears once. Engine time covers prepared query execution, including
input reads, decoding, operators, output construction, validation and certification.
A join in a TPC-H statement stays in TPC-H. The rows group whole queries.
Share uses the common cohort’s total engine time. The four time components
add to SQL through Arrow before rounding. Session setup is separate.

| Query family | Cases | Engine share | SQL declaration, s | Engine, s | Other collect, s | Arrow, s | SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| TPC-H | 21 | 36.01% | 0.003936 | 1.356745 | 0.019350 | 0.001787 | 1.381819 |
| Joins | 24 | 21.01% | 0.003318 | 0.791591 | 0.014318 | 0.001514 | 0.810741 |
| Grouping | 24 | 17.68% | 0.007671 | 0.666225 | 0.014692 | 0.046604 | 0.735192 |
| Top-K | 9 | 8.46% | 0.001097 | 0.318617 | 0.006190 | 0.000736 | 0.326640 |
| Wide scans | 4 | 8.01% | 0.004982 | 0.301730 | 0.005496 | 0.042565 | 0.354773 |
| Filters | 10 | 3.47% | 0.001495 | 0.130818 | 0.005545 | 0.000602 | 0.138460 |
| Lookups | 9 | 2.11% | 0.014559 | 0.079608 | 0.011753 | 0.129903 | 0.235823 |
| Distinct | 5 | 1.57% | 0.000626 | 0.059256 | 0.002571 | 0.000294 | 0.062747 |
| Sets | 2 | 1.35% | 0.000286 | 0.051005 | 0.001137 | 0.000117 | 0.052545 |
| Windows | 1 | 0.31% | 0.000152 | 0.011852 | 0.000532 | 0.000053 | 0.012588 |
| **All common answers** | 109 | 100.00% | 0.038122 | 3.767448 | 0.081583 | 0.224175 | 4.111328 |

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
| Standard (80) | 2.404795 | 1.686237 | 2.184582 | 1.813931 |
| TPC-H (21) | 1.381819 | 0.552114 | 0.697298 | 0.739641 |
| Constrained (8) | 0.324714 | 0.302932 | 0.346990 | 0.393777 |

## Query families on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H (21) | 1.381819 | 0.552114 | 0.697298 | 0.739641 |
| Joins (24) | 0.810741 | 0.488573 | 0.541368 | 0.469454 |
| Grouping (24) | 0.735192 | 0.628147 | 0.714763 | 0.756354 |
| Wide scans (4) | 0.354773 | 0.245560 | 0.386887 | 0.254965 |
| Top-K (9) | 0.326640 | 0.259313 | 0.410632 | 0.390498 |
| Lookups (9) | 0.235823 | 0.194148 | 0.226643 | 0.143170 |
| Filters (10) | 0.138460 | 0.065741 | 0.089436 | 0.086885 |
| Distinct (5) | 0.062747 | 0.062900 | 0.094539 | 0.057761 |
| Sets (2) | 0.052545 | 0.040427 | 0.061786 | 0.039111 |
| Windows (1) | 0.012588 | 0.004359 | 0.005518 | 0.009512 |

## Original categories on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H query workload (21) | 1.381819 | 0.552114 | 0.697298 | 0.739641 |
| Distribution sensitivity (33) | 0.857191 | 0.697738 | 0.805437 | 0.632589 |
| Join scale & fanout (16) | 0.580161 | 0.349980 | 0.400698 | 0.338066 |
| Projection & width (12) | 0.523171 | 0.436603 | 0.714045 | 0.591200 |
| Constrained memory (8) | 0.324714 | 0.302932 | 0.346990 | 0.393777 |
| Event analytics mix (11) | 0.229745 | 0.102966 | 0.135910 | 0.143847 |
| Operational BI mix (8) | 0.214527 | 0.098949 | 0.128492 | 0.108228 |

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
| SQL through Arrow | 4.341663 | 4.373634 | 0.031971 |
| Including session setup | 4.511398 | 4.545648 | 0.034249 |

**Drop** on the SQL-through-Arrow total.
