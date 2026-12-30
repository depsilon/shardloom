## ShardLoom by input on the same build

File preparation is separate. Only the full Parquet workflow determines retention.

| Clock in seconds, 111 calls | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014256 | 0.014368 | 0.014522 | 0.014645 |
| Context creation | 0.154599 | 0.155440 | 0.156305 | 0.156301 |
| Registration | 0.000880 | 0.000891 | 0.000889 | 0.000887 |
| Session setup | 0.169736 | 0.170699 | 0.171716 | 0.171833 |
| SQL declaration | 0.042402 | 0.044570 | 0.042895 | 0.042524 |
| Engine execution | 3.943040 | 6.920638 | 5.356318 | 3.400636 |
| Other work inside `collect()` | 0.082872 | 0.203660 | 0.074128 | 0.069044 |
| Public `collect()` | 4.025911 | 7.124298 | 5.430446 | 3.469681 |
| Arrow export | 0.273350 | 0.268944 | 0.269173 | 0.275597 |
| Execution through Arrow | 4.299261 | 7.393242 | 5.699619 | 3.745278 |
| **SQL through Arrow** | 4.341663 | 7.437812 | 5.742514 | 3.787801 |
| **With session setup** | 4.511398 | 7.608511 | 5.914230 | 3.959634 |

### Engine execution by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.077309 | 0.482800 | 0.321758 | 0.199287 |
| Filters | 10 | 0.127425 | 0.264055 | 0.158627 | 0.081908 |
| Grouping | 25 | 0.720451 | 1.154436 | 1.023234 | 0.678662 |
| Distinct | 5 | 0.057969 | 0.088327 | 0.060780 | 0.038572 |
| Top-K | 9 | 0.313676 | 0.578603 | 0.806895 | 0.296375 |
| Joins | 24 | 0.778502 | 1.537502 | 0.944818 | 0.709816 |
| Sets | 2 | 0.049592 | 0.058383 | 0.047323 | 0.028741 |
| Windows | 1 | 0.011746 | 0.042842 | 0.013571 | 0.014207 |
| Wide scans | 4 | 0.299402 | 0.000712 | 0.000412 | 0.131733 |
| TPC-H | 22 | 1.506967 | 2.712978 | 1.978900 | 1.221334 |

### SQL through Arrow by family, seconds

| Family | Cases | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Lookups | 9 | 0.234348 | 0.654692 | 0.477193 | 0.357682 |
| Filters | 10 | 0.134854 | 0.278715 | 0.165337 | 0.088462 |
| Grouping | 25 | 0.791651 | 1.239530 | 1.089240 | 0.745919 |
| Distinct | 5 | 0.061380 | 0.095442 | 0.063756 | 0.041504 |
| Top-K | 9 | 0.321553 | 0.603478 | 0.813687 | 0.302423 |
| Joins | 24 | 0.797415 | 1.572972 | 0.961792 | 0.726289 |
| Sets | 2 | 0.051092 | 0.061395 | 0.048636 | 0.030643 |
| Windows | 1 | 0.012466 | 0.044297 | 0.014218 | 0.014862 |
| Wide scans | 4 | 0.352007 | 0.066113 | 0.052134 | 0.182936 |
| TPC-H | 22 | 1.584897 | 2.821178 | 2.056519 | 1.297083 |

## Matched answers on local inputs and saved competitors (109)

| Clock in seconds | ShardLoom Parquet | ShardLoom Direct Vortex | ShardLoom ORC | ShardLoom Arrow IPC | Polars Parquet | DuckDB Parquet | DataFusion Parquet |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Imports | 0.014256 | 0.014368 | 0.014522 | 0.014645 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.154599 | 0.155440 | 0.156305 | 0.156301 | 0.000368 | 0.052136 | 0.002136 |
| Registration | 0.000880 | 0.000891 | 0.000889 | 0.000887 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.169736 | 0.170699 | 0.171716 | 0.171833 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.037650 | 0.039791 | 0.038087 | 0.037764 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 3.739774 | 6.622163 | 5.087123 | 3.208378 | — | — | — |
| Other work inside `collect()` | 0.079766 | 0.198302 | 0.071223 | 0.066267 | — | — | — |
| Public `collect()` | 3.819540 | 6.820465 | 5.158345 | 3.274645 | 2.318495 | — | — |
| Arrow export | 0.227319 | 0.222382 | 0.222933 | 0.228930 | 0.214507 | — | — |
| Execution through Arrow | 4.046859 | 7.042847 | 5.381278 | 3.503576 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 4.084509 | 7.082638 | 5.419365 | 3.541340 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 4.254244 | 7.253337 | 5.591081 | 3.713173 | 2.863094 | 3.470457 | 3.330499 |

## Local Parquet timing on 109 common answers

| Clock in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| Imports | 0.014256 | 0.320538 | 0.180385 | 0.374733 |
| Context creation | 0.154599 | 0.000368 | 0.052136 | 0.002136 |
| Parquet registration | 0.000880 | 0.000905 | 0.009066 | 0.006281 |
| Session setup | 0.169736 | 0.321811 | 0.241586 | 0.383150 |
| SQL declaration | 0.037650 | 0.008280 | 0.069405 | 0.027008 |
| Engine execution | 3.739774 | — | — | — |
| Other work inside `collect()` | 0.079766 | — | — | — |
| Public `collect()` | 3.819540 | 2.318495 | — | — |
| Arrow export | 0.227319 | 0.214507 | — | — |
| Execution through Arrow | 4.046859 | 2.533002 | 3.159465 | 2.920340 |
| **SQL through Arrow** | 4.084509 | 2.541283 | 3.228870 | 2.947349 |
| **With session setup** | 4.254244 | 2.863094 | 3.470457 | 3.330499 |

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
| Selective joins and late payloads | 11 | 0.818192 | 0.332927 | 0.485266 | 27.1% |
| Direct joins, outer joins and fanout | 22 | 0.724226 | 0.429731 | 0.294495 | 16.4% |
| Repeated inputs and subqueries | 9 | 0.446659 | 0.192092 | 0.254567 | 14.2% |
| Grouping and DISTINCT | 30 | 0.865590 | 0.638792 | 0.226799 | 12.7% |
| Lookups and filters | 19 | 0.369202 | 0.158682 | 0.210520 | 11.8% |
| Wide scans | 4 | 0.352007 | 0.204993 | 0.147014 | 8.2% |
| Decimal and conditional reductions | 2 | 0.123521 | 0.032820 | 0.090702 | 5.1% |
| Top-K | 9 | 0.321553 | 0.263112 | 0.058441 | 3.3% |
| Sets | 2 | 0.051092 | 0.036130 | 0.014961 | 0.8% |
| Windows | 1 | 0.012466 | 0.004359 | 0.008106 | 0.5% |
| **All common answers** | 109 | 4.084509 | 2.293637 | 1.790871 | 100.0% |

## ShardLoom query time by family

Each statement appears once. Engine time covers prepared query execution, including
input reads, decoding, operators, output construction, validation and certification.
A join in a TPC-H statement stays in TPC-H. The rows group whole queries.
Share uses the common cohort’s total engine time. The four time components
add to SQL through Arrow before rounding. Session setup is separate.

| Query family | Cases | Engine share | SQL declaration, s | Engine, s | Other collect, s | Arrow, s | SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| TPC-H | 21 | 35.77% | 0.003943 | 1.337611 | 0.018966 | 0.001841 | 1.362361 |
| Joins | 24 | 20.82% | 0.003265 | 0.778502 | 0.014137 | 0.001511 | 0.797415 |
| Grouping | 24 | 18.36% | 0.007657 | 0.686542 | 0.014436 | 0.048399 | 0.757033 |
| Top-K | 9 | 8.39% | 0.001094 | 0.313676 | 0.006040 | 0.000742 | 0.321553 |
| Wide scans | 4 | 8.01% | 0.005076 | 0.299402 | 0.005312 | 0.042217 | 0.352007 |
| Filters | 10 | 3.41% | 0.001468 | 0.127425 | 0.005375 | 0.000587 | 0.134854 |
| Lookups | 9 | 2.07% | 0.014131 | 0.077309 | 0.011362 | 0.131546 | 0.234348 |
| Distinct | 5 | 1.55% | 0.000606 | 0.057969 | 0.002508 | 0.000297 | 0.061380 |
| Sets | 2 | 1.33% | 0.000271 | 0.049592 | 0.001108 | 0.000120 | 0.051092 |
| Windows | 1 | 0.31% | 0.000140 | 0.011746 | 0.000522 | 0.000058 | 0.012466 |
| **All common answers** | 109 | 100.00% | 0.037650 | 3.739774 | 0.079766 | 0.227319 | 4.084509 |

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
| Standard (80) | 2.400990 | 1.686237 | 2.184582 | 1.813931 |
| TPC-H (21) | 1.362361 | 0.552114 | 0.697298 | 0.739641 |
| Constrained (8) | 0.321157 | 0.302932 | 0.346990 | 0.393777 |

## Query families on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H (21) | 1.362361 | 0.552114 | 0.697298 | 0.739641 |
| Joins (24) | 0.797415 | 0.488573 | 0.541368 | 0.469454 |
| Grouping (24) | 0.757033 | 0.628147 | 0.714763 | 0.756354 |
| Wide scans (4) | 0.352007 | 0.245560 | 0.386887 | 0.254965 |
| Top-K (9) | 0.321553 | 0.259313 | 0.410632 | 0.390498 |
| Lookups (9) | 0.234348 | 0.194148 | 0.226643 | 0.143170 |
| Filters (10) | 0.134854 | 0.065741 | 0.089436 | 0.086885 |
| Distinct (5) | 0.061380 | 0.062900 | 0.094539 | 0.057761 |
| Sets (2) | 0.051092 | 0.040427 | 0.061786 | 0.039111 |
| Windows (1) | 0.012466 | 0.004359 | 0.005518 | 0.009512 |

## Original categories on the same common answers

| SQL through Arrow in seconds | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| TPC-H query workload (21) | 1.362361 | 0.552114 | 0.697298 | 0.739641 |
| Distribution sensitivity (33) | 0.842083 | 0.697738 | 0.805437 | 0.632589 |
| Join scale & fanout (16) | 0.571696 | 0.349980 | 0.400698 | 0.338066 |
| Projection & width (12) | 0.517120 | 0.436603 | 0.714045 | 0.591200 |
| Constrained memory (8) | 0.321157 | 0.302932 | 0.346990 | 0.393777 |
| Event analytics mix (11) | 0.260383 | 0.102966 | 0.135910 | 0.143847 |
| Operational BI mix (8) | 0.209708 | 0.098949 | 0.128492 | 0.108228 |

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
| SQL through Arrow | 4.394474 | 4.341663 | -0.052811 |
| Including session setup | 4.566822 | 4.511398 | -0.055424 |

**Retain** on the SQL-through-Arrow total.
