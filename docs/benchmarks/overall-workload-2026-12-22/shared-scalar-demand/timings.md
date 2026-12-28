## ShardLoom by input on the same build

File preparation is separate. Only the full Parquet workflow determines retention.

| Clock in seconds, 111 calls | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014624 | 0.014664 | 0.014601 | 0.014833 |
| Context creation | 0.158037 | 0.157157 | 0.156838 | 0.159457 |
| Registration | 0.000904 | 0.000902 | 0.000890 | 0.000910 |
| Session setup | 0.173564 | 0.172723 | 0.172329 | 0.175200 |
| SQL declaration | 0.043514 | 0.044967 | 0.043045 | 0.043202 |
| Engine execution | 5.380977 | 8.623373 | 7.566039 | 5.012385 |
| Other work inside `collect()` | 0.084888 | 0.206588 | 0.075060 | 0.069611 |
| Public `collect()` | 5.465865 | 8.829960 | 7.641099 | 5.081996 |
| Arrow export | 0.285152 | 0.280450 | 0.279738 | 0.287083 |
| Execution through Arrow | 5.751017 | 9.110410 | 7.920837 | 5.369079 |
| **SQL through Arrow** | 5.794531 | 9.155377 | 7.963882 | 5.412281 |
| **With session setup** | 5.968096 | 9.328100 | 8.136211 | 5.587481 |

### Engine execution by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.078659 | 0.483401 | 0.317708 | 0.221329 |
| Filters | 10 | 0.140671 | 0.273359 | 0.172168 | 0.092229 |
| Grouping | 25 | 0.761512 | 1.211385 | 1.158259 | 0.778028 |
| Distinct | 5 | 0.058386 | 0.087610 | 0.061880 | 0.038762 |
| Top-K | 9 | 0.332674 | 0.590748 | 0.956882 | 0.468411 |
| Joins | 24 | 1.280766 | 2.386836 | 1.526832 | 1.192315 |
| Sets | 2 | 0.050949 | 0.057297 | 0.048400 | 0.029300 |
| Windows | 1 | 0.012060 | 0.068295 | 0.013624 | 0.014900 |
| Wide scans | 4 | 0.515523 | 0.000706 | 0.696631 | 0.346458 |
| TPC-H | 22 | 2.149776 | 3.463737 | 2.613653 | 1.830655 |

### SQL through Arrow by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.241255 | 0.658251 | 0.472099 | 0.384103 |
| Filters | 10 | 0.148199 | 0.288287 | 0.178958 | 0.098735 |
| Grouping | 25 | 0.832091 | 1.300232 | 1.228997 | 0.845300 |
| Distinct | 5 | 0.061828 | 0.094933 | 0.064955 | 0.041672 |
| Top-K | 9 | 0.340759 | 0.615933 | 0.963735 | 0.474415 |
| Joins | 24 | 1.300072 | 2.423170 | 1.544302 | 1.209046 |
| Sets | 2 | 0.052552 | 0.060363 | 0.049745 | 0.031217 |
| Windows | 1 | 0.012767 | 0.069760 | 0.014275 | 0.015558 |
| Wide scans | 4 | 0.572737 | 0.067422 | 0.751745 | 0.403133 |
| TPC-H | 22 | 2.232271 | 3.577026 | 2.695071 | 1.909102 |

## Matched answers on local inputs and saved competitors (109)

| Clock in seconds | ShardLoom Parquet | ShardLoom Direct Vortex | ShardLoom ORC | ShardLoom Arrow IPC | Polars Parquet | DuckDB Parquet | DataFusion Parquet |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Imports | 0.014624 | 0.014664 | 0.014601 | 0.014833 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.158037 | 0.157157 | 0.156838 | 0.159457 | 0.000368 | 0.052136 | 0.002136 |
| Registration | 0.000904 | 0.000902 | 0.000890 | 0.000910 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.173564 | 0.172723 | 0.172329 | 0.175200 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.038550 | 0.040157 | 0.038186 | 0.038330 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 4.996760 | 8.082825 | 7.098427 | 4.642308 | — | — | — |
| Other work inside `collect()` | 0.081732 | 0.201155 | 0.072109 | 0.066791 | — | — | — |
| Public `collect()` | 5.078492 | 8.283980 | 7.170535 | 4.709099 | 2.318495 | — | — |
| Arrow export | 0.235244 | 0.228882 | 0.229679 | 0.237958 | 0.214507 | — | — |
| Execution through Arrow | 5.313736 | 8.512862 | 7.400214 | 4.947057 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 5.352286 | 8.553019 | 7.438400 | 4.985387 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 5.525850 | 8.725742 | 7.610729 | 5.160588 | 2.863094 | 3.470457 | 3.330499 |

## Local Parquet timing on 109 common answers

| Clock in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014624 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.158037 | 0.000368 | 0.052136 | 0.002136 |
| Parquet registration | 0.000904 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.173564 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.038550 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 4.996760 | — | — | — |
| Other work inside `collect()` | 0.081732 | — | — | — |
| Public `collect()` | 5.078492 | 2.318495 | — | — |
| Arrow export | 0.235244 | 0.214507 | — | — |
| Execution through Arrow | 5.313736 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 5.352286 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 5.525850 | 2.863094 | 3.470457 | 3.330499 |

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
| Selective joins and late payloads | 11 | 1.318268 | 0.332927 | 0.985341 | 32.2% |
| Direct joins, outer joins and fanout | 22 | 0.995773 | 0.429731 | 0.566042 | 18.5% |
| Wide scans | 4 | 0.572737 | 0.204993 | 0.367744 | 12.0% |
| Repeated inputs and subqueries | 9 | 0.536744 | 0.192092 | 0.344652 | 11.3% |
| Grouping and DISTINCT | 30 | 0.927384 | 0.638792 | 0.288592 | 9.4% |
| Lookups and filters | 19 | 0.389454 | 0.158682 | 0.230772 | 7.5% |
| Decimal and conditional reductions | 2 | 0.205849 | 0.032820 | 0.173030 | 5.7% |
| Top-K | 9 | 0.340759 | 0.263112 | 0.077647 | 2.5% |
| Sets | 2 | 0.052552 | 0.036130 | 0.016421 | 0.5% |
| Windows | 1 | 0.012767 | 0.004359 | 0.008408 | 0.3% |
| **All common answers** | 109 | 5.352286 | 2.293637 | 3.058649 | 100.0% |

## ShardLoom query time by family

Each statement appears once. Engine time covers prepared query execution, including
input reads, decoding, operators, output construction, validation and certification.
A join in a TPC-H statement stays in TPC-H. The rows group whole queries.
Share uses the common cohort’s total engine time. The four time components
add to SQL through Arrow before rounding. Session setup is separate.

| Query family | Cases | Engine share | SQL declaration, s | Engine, s | Other collect, s | Arrow, s | SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| TPC-H | 21 | 36.01% | 0.003972 | 1.799281 | 0.019367 | 0.001858 | 1.824478 |
| Joins | 24 | 25.63% | 0.003405 | 1.280766 | 0.014402 | 0.001498 | 1.300072 |
| Grouping | 24 | 14.57% | 0.007727 | 0.727790 | 0.014716 | 0.047406 | 0.797639 |
| Wide scans | 4 | 10.32% | 0.005019 | 0.515523 | 0.005498 | 0.046697 | 0.572737 |
| Top-K | 9 | 6.66% | 0.001127 | 0.332674 | 0.006198 | 0.000760 | 0.340759 |
| Filters | 10 | 2.82% | 0.001449 | 0.140671 | 0.005479 | 0.000598 | 0.148199 |
| Lookups | 9 | 1.57% | 0.014816 | 0.078659 | 0.011844 | 0.135936 | 0.241255 |
| Distinct | 5 | 1.17% | 0.000595 | 0.058386 | 0.002538 | 0.000309 | 0.061828 |
| Sets | 2 | 1.02% | 0.000303 | 0.050949 | 0.001172 | 0.000128 | 0.052552 |
| Windows | 1 | 0.24% | 0.000137 | 0.012060 | 0.000517 | 0.000053 | 0.012767 |
| **All common answers** | 109 | 100.00% | 0.038550 | 4.996760 | 0.081732 | 0.235244 | 5.352286 |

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
| Standard (80) | 3.183630 | 1.686237 | 2.184582 | 1.813931 |
| TPC-H (21) | 1.824478 | 0.552114 | 0.697298 | 0.739641 |
| Constrained (8) | 0.344177 | 0.302932 | 0.346990 | 0.393777 |

## Query families on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H (21) | 1.824478 | 0.552114 | 0.697298 | 0.739641 |
| Joins (24) | 1.300072 | 0.488573 | 0.541368 | 0.469454 |
| Grouping (24) | 0.797639 | 0.628147 | 0.714763 | 0.756354 |
| Wide scans (4) | 0.572737 | 0.245560 | 0.386887 | 0.254965 |
| Top-K (9) | 0.340759 | 0.259313 | 0.410632 | 0.390498 |
| Lookups (9) | 0.241255 | 0.194148 | 0.226643 | 0.143170 |
| Filters (10) | 0.148199 | 0.065741 | 0.089436 | 0.086885 |
| Distinct (5) | 0.061828 | 0.062900 | 0.094539 | 0.057761 |
| Sets (2) | 0.052552 | 0.040427 | 0.061786 | 0.039111 |
| Windows (1) | 0.012767 | 0.004359 | 0.005518 | 0.009512 |

## Original categories on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H query workload (21) | 1.824478 | 0.552114 | 0.697298 | 0.739641 |
| Join scale & fanout (16) | 1.044992 | 0.349980 | 0.400698 | 0.338066 |
| Distribution sensitivity (33) | 0.904084 | 0.697738 | 0.805437 | 0.632589 |
| Projection & width (12) | 0.751239 | 0.436603 | 0.714045 | 0.591200 |
| Constrained memory (8) | 0.344177 | 0.302932 | 0.346990 | 0.393777 |
| Event analytics mix (11) | 0.263171 | 0.102966 | 0.135910 | 0.143847 |
| Operational BI mix (8) | 0.220145 | 0.098949 | 0.128492 | 0.108228 |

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
| SQL through Arrow | 5.809059 | 5.794531 | -0.014527 |
| Including session setup | 5.983289 | 5.968096 | -0.015194 |

**Retain** on the SQL-through-Arrow total.
